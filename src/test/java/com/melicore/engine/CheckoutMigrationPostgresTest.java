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
        Flyway.configure().dataSource(url, "postgres", password).target("3").load().migrate();
        try (var connection = DriverManager.getConnection(url, "postgres", password);
             var statement = connection.createStatement()) {
            statement.executeUpdate("INSERT INTO checkout_orders "
                    + "(id, owner, idempotency_key, product_id, quantity, amount, status, created_at) VALUES "
                    + "('00000000-0000-0000-0000-000000000001', 'legacy', 'approved', 'product', 1, 10.00, 'PENDING', CURRENT_TIMESTAMP), "
                    + "('00000000-0000-0000-0000-000000000002', 'legacy', 'pending', 'product', 1, 10.00, 'PENDING', CURRENT_TIMESTAMP)");
            statement.executeUpdate("INSERT INTO outbox_events "
                    + "(id, aggregate_type, aggregate_id, event_type, payload, created_at) VALUES "
                    + "(gen_random_uuid(), 'ORDER', '00000000-0000-0000-0000-000000000001', "
                    + "'PAYMENT_APPROVED', '{}', CURRENT_TIMESTAMP)");
            Flyway.configure().dataSource(url, "postgres", password).load().migrate();
            try (var rows = statement.executeQuery("SELECT indexdef FROM pg_indexes "
                    + "WHERE schemaname = 'public' AND indexname = 'outbox_pending_created_idx'")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).contains("last_attempted_at", "created_at", "id", "WHERE (processed = false)");
            }
            try (var rows = statement.executeQuery("SELECT payment_status FROM checkout_orders WHERE owner = 'legacy' ORDER BY id")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("APPROVED");
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("PENDING");
            }
            try (var rows = statement.executeQuery("SELECT traceparent, tracestate FROM outbox_events")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isNull();
                assertThat(rows.getString(2)).isNull();
            }
            assertThat(statement.executeUpdate("UPDATE checkout_orders SET traceparent = "
                    + "'00-0123456789abcdef0123456789abcdef-0123456789abcdef-01', tracestate = 'vendor=value' "
                    + "WHERE id = '00000000-0000-0000-0000-000000000001'")).isEqualTo(1);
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
