package com.melicore.engine;

import java.sql.Timestamp;
import java.time.Instant;

public class TestDatabaseClock {
    public static Timestamp now() {
        return Timestamp.from(Instant.now());
    }
}
