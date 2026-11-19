/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.resourcegroups.db;

import com.google.common.collect.ImmutableMap;
import org.jdbi.v3.core.Jdbi;
import org.jdbi.v3.sqlobject.SqlObjectPlugin;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.plugin.resourcegroups.db.SupportedDatabase.POSTGRESQL;
import static java.util.Objects.requireNonNull;

public final class TestingResourceGroupsDatabase
{
    private static final AtomicInteger SCHEMA_COUNTER = new AtomicInteger();
    private static final Map<SupportedDatabase, JdbcDatabaseContainer<?>> CONTAINERS = new ConcurrentHashMap<>();

    private final SupportedDatabase databaseType;
    private final JdbcDatabaseContainer<?> container;
    private final String jdbcUrl;
    private final String user;
    private final String password;
    private final Jdbi jdbi;
    private final TestingResourceGroupsDao dao;

    private TestingResourceGroupsDatabase(SupportedDatabase databaseType, JdbcDatabaseContainer<?> container, String jdbcUrl, String user, String password)
    {
        this.databaseType = requireNonNull(databaseType, "databaseType is null");
        this.container = requireNonNull(container, "container is null");
        this.jdbcUrl = requireNonNull(jdbcUrl, "jdbcUrl is null");
        this.user = requireNonNull(user, "user is null");
        this.password = requireNonNull(password, "password is null");
        this.jdbi = Jdbi.create(ClassLoaderAwareConnectionFactory.create(jdbcUrl, user, password));
        this.dao = jdbi.installPlugin(new SqlObjectPlugin()).onDemand(TestingResourceGroupsDao.class);
    }

    public static TestingResourceGroupsDatabase create()
    {
        return create(POSTGRESQL);
    }

    public static TestingResourceGroupsDatabase create(SupportedDatabase databaseType)
    {
        JdbcDatabaseContainer<?> container = CONTAINERS.computeIfAbsent(databaseType, TestingResourceGroupsDatabase::startContainer);
        String schema = "resource_groups_test_" + SCHEMA_COUNTER.incrementAndGet();
        String user = container.getUsername();
        String jdbcUrl = switch (databaseType) {
            case POSTGRESQL -> createPostgresqlSchema(container, schema);
            case MYSQL -> {
                user = "root";
                yield createMysqlDatabase(container, schema);
            }
            case ORACLE -> throw new UnsupportedOperationException("Unsupported database: " + databaseType);
        };
        new FlywayDatabaseMigrator(jdbcUrl, user, container.getPassword(), SupportedDatabase.requireSupported(jdbcUrl).getMigrationLocation()).migrate();
        return new TestingResourceGroupsDatabase(databaseType, container, jdbcUrl, user, container.getPassword());
    }

    private static JdbcDatabaseContainer<?> startContainer(SupportedDatabase databaseType)
    {
        JdbcDatabaseContainer<?> container = switch (databaseType) {
            case POSTGRESQL -> new PostgreSQLContainer("postgres:18");
            case MYSQL -> new MySQLContainer("mysql:8.0.36");
            case ORACLE -> throw new UnsupportedOperationException("Unsupported database: " + databaseType);
        };
        container.start();
        return container;
    }

    private static String createPostgresqlSchema(JdbcDatabaseContainer<?> container, String schema)
    {
        execute(container, "CREATE SCHEMA " + schema);
        return container.getJdbcUrl() + (container.getJdbcUrl().contains("?") ? "&" : "?") + "currentSchema=" + schema;
    }

    // The default MySQL test user can only access the initial database, so databases are created as root
    private static String createMysqlDatabase(JdbcDatabaseContainer<?> container, String database)
    {
        execute(container, "root", "CREATE DATABASE " + database);
        return container.getJdbcUrl().replaceFirst("/[^/?]+(\\?|$)", "/" + database + "$1");
    }

    private static void execute(JdbcDatabaseContainer<?> container, String sql)
    {
        execute(container, container.getUsername(), sql);
    }

    private static void execute(JdbcDatabaseContainer<?> container, String user, String sql)
    {
        try (Connection connection = ClassLoaderAwareConnectionFactory.create(container.getJdbcUrl(), user, container.getPassword()).openConnection();
                Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
        catch (SQLException e) {
            throw new RuntimeException("Failed to execute: " + sql, e);
        }
    }

    public boolean isUniqueViolation(SQLException exception)
    {
        return switch (databaseType) {
            case POSTGRESQL -> exception.getSQLState().equals("23505");
            case MYSQL -> exception.getErrorCode() == 1062;
            case ORACLE -> throw new UnsupportedOperationException("Unsupported database: " + databaseType);
        };
    }

    public boolean isCheckViolation(SQLException exception)
    {
        return switch (databaseType) {
            case POSTGRESQL -> exception.getSQLState().equals("23514");
            case MYSQL -> exception.getErrorCode() == 3819;
            case ORACLE -> throw new UnsupportedOperationException("Unsupported database: " + databaseType);
        };
    }

    public String getJdbcUrl()
    {
        return jdbcUrl;
    }

    public String getContainerId()
    {
        return container.getContainerId();
    }

    public String getUser()
    {
        return user;
    }

    public String getPassword()
    {
        return password;
    }

    public TestingResourceGroupsDao getDao()
    {
        return dao;
    }

    public Map<String, String> getConfigurationProperties()
    {
        return ImmutableMap.<String, String>builder()
                .put("resource-groups.config-db-url", jdbcUrl)
                .put("resource-groups.config-db-user", user)
                .put("resource-groups.config-db-password", password)
                .buildOrThrow();
    }
}
