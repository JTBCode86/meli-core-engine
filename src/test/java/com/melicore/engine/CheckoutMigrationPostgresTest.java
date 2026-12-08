package com.melicore.engine;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.sql.DriverManager;
import java.sql.SQLException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@EnabledIfEnvironmentVariable(named = "MELICORE_TEST_POSTGRES_URL", matches = ".+")
class CheckoutMigrationPostgresTest {
    @Test
    void migrationCreatesOwnerScopedIdempotencyConstraint() throws Exception {
        String url = System.getenv("MELICORE_TEST_POSTGRES_URL");
        String password = System.getenv("MELICORE_TEST_POSTGRES_PASSWORD");
        Flyway.configure().dataSource(url, "postgres", password).load().migrate();
        try (var connection = DriverManager.getConnection(url, "postgres", password);
             var statement = connection.createStatement()) {
            String insert = "INSERT INTO checkout_orders "
                    + "(id, owner, idempotency_key, product_id, quantity, amount, status, created_at) VALUES "
                    + "(gen_random_uuid(), 'alice', 'key', 'product', 1, 10.00, 'PENDING', CURRENT_TIMESTAMP)";
            statement.executeUpdate(insert);
            assertThatThrownBy(() -> statement.executeUpdate(insert))
                    .isInstanceOf(SQLException.class)
                    .extracting(e -> ((SQLException) e).getSQLState()).isEqualTo("23505");
            assertThat(statement.executeUpdate(insert.replace("'alice'", "'bob'"))).isEqualTo(1);
        }
    }
}
