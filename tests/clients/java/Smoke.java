import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;

public class Smoke {
    static void check(boolean ok, String msg) {
        if (!ok) {
            throw new AssertionError(msg);
        }
    }

    public static void main(String[] args) {
        String host = System.getenv().getOrDefault("CHILUX_HOST", "127.0.0.1");
        int port = Integer.parseInt(System.getenv().getOrDefault("CHILUX_PORT", "6379"));
        String prefix = "chilux:smoke:java:";
        try (Jedis j = new Jedis(new HostAndPort(host, port))) {
            check("PONG".equals(j.ping()), "PING");
            j.del(prefix + "k1", prefix + "k2", prefix + "counter");
            check("OK".equals(j.setex(prefix + "k1", 60, "value")), "SETEX");
            check("value".equals(j.get(prefix + "k1")), "GET");
            long ttl = j.ttl(prefix + "k1");
            check(ttl > 0 && ttl <= 60, "TTL");
            check(j.incr(prefix + "counter") == 1, "INCR");
            check(j.append(prefix + "k1", "!") == 6, "APPEND");
            j.mset(prefix + "k2", "second");
            var values = j.mget(prefix + "k1", prefix + "k2");
            check(values.size() == 2 && "value!".equals(values.get(0))
                    && "second".equals(values.get(1)), "MGET");
            check(j.exists(prefix + "k1", prefix + "k2") == 2, "EXISTS");

            String info = j.info("server");
            check(info.contains("redis_version"), "INFO");

            Set<String> found = new HashSet<>();
            String cursor = "0";
            ScanParams params = new ScanParams().match(prefix + "*").count(10);
            do {
                ScanResult<String> result = j.scan(cursor, params);
                found.addAll(result.getResult());
                cursor = result.getCursor();
            } while (!cursor.equals("0"));
            check(found.contains(prefix + "k1") && found.contains(prefix + "counter"), "SCAN");

            var pipe = j.pipelined();
            pipe.set(prefix + "k2", "pipelineset");
            pipe.get(prefix + "k2");
            var replies = pipe.syncAndReturnAll();
            check("OK".equals(replies.get(0)) && "pipelineset".equals(replies.get(1)), "pipeline");

            check(j.del(prefix + "k1", prefix + "k2", prefix + "counter") == 3, "DEL");
            String version = System.getProperty("chilux.jedis.version");
            if (version == null || version.isEmpty()) {
                version = Jedis.class.getPackage().getImplementationVersion();
            }
            System.out.println("java (jedis " + (version == null ? "unknown" : version) + "): ok");
        }
    }
}
