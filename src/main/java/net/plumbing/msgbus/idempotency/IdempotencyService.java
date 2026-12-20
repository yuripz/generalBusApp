package net.plumbing.msgbus.idempotency;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.concurrent.TimeUnit;

/**
 * Идемпотентность входящих запросов. Без Spring-аннотаций: все методы статические,
 * инициализация - явным вызовом init(...) при старте приложения.
 *
 * В Hazelcast хранится ТОЛЬКО маркер: ключ (128 бит хеша) -> {состояние, Queue_Id первого экземпляра, его Link_Queue_Id}.
 * Ответ в памяти не держим: он читается из БД (MessageUtils.ReadConfirmation).
 * Срок жизни записей ограничен TTL, который задаётся при putIfAbsent / set.
 */
public final class IdempotencyService {
    private static final Logger log = LoggerFactory.getLogger(IdempotencyService.class);
    public static final String MAP_NAME = "msgbus-idempotency";

    public enum State { IN_PROGRESS, DONE }
    public enum Outcome { FIRST, DUPLICATE_DONE, BUSY }

    /** linkQueueId - Link_Queue_Id первого экземпляра (null, если связанного сообщения не было). */
    public record Entry(State state, long ownerQueueId, Long linkQueueId) implements Serializable {}
    public record Acquire(Outcome outcome, Entry entry) {}

    private static volatile IMap<String, Entry> map;     // null => идемпотентность выключена
    private static volatile long inProgressTtlSec;
    private static volatile long doneTtlSec;
    private static volatile long waitMs;

    private IdempotencyService() {}

    /**
     * Вызвать один раз при старте, после создания HazelcastInstance.
     * @param inProgressTtlSec TTL маркера "обрабатывается" (страховка, если обработчик умер), например 120
     * @param doneTtlSec       TTL маркера "обработано" = окно, в котором клиент может повторить запрос, например 3600
     * @param waitMs           сколько дубликат ждёт завершения первого экземпляра, например 30000
     */
    public static synchronized void init(HazelcastInstance hz, long inProgressTtlSec, long doneTtlSec, long waitMs) {
        IdempotencyService.inProgressTtlSec = inProgressTtlSec;
        IdempotencyService.doneTtlSec = doneTtlSec;
        IdempotencyService.waitMs = waitMs;
        IdempotencyService.map = hz.getMap(MAP_NAME);
        log.info("idempotency IdempotencyService.init: inProgressTtlSec={}, doneTtlSec={}, waitMs={}", inProgressTtlSec, doneTtlSec, waitMs);
    }

    /** Выключить (например, при остановке приложения). */
    public static synchronized void shutdown() {
        log.info("idempotency: IdempotencyService.shutdown!" );
        map = null; }

    public static boolean isEnabled() {
        return false;
       // log.info("idempotency IdempotencyService.isEnabled: map != null=`{}`", (map!=null) );
        // return map != null;
    }

    /** SHA-256, усечённый до 128 бит (32 hex-символа) - чтобы ключ в памяти был компактным. */
    public static String key(int operationId, String subSysCod, CharSequence body) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update((operationId + "|" + subSysCod + "|").getBytes(StandardCharsets.UTF_8));
            md.update(body.toString().getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(md.digest(), 0, 16);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public static Acquire tryAcquire(String key, long queueId) throws InterruptedException {
        final IMap<String, Entry> m = map;
        Entry mine = new Entry(State.IN_PROGRESS, queueId, null);
        long deadline = System.currentTimeMillis() + waitMs;
        while (true) {
            Entry prev = m.putIfAbsent(key, mine, inProgressTtlSec, TimeUnit.SECONDS);
            if (prev == null) return new Acquire(Outcome.FIRST, null);
            if (prev.state() == State.DONE) return new Acquire(Outcome.DUPLICATE_DONE, prev);
            if (System.currentTimeMillis() >= deadline) return new Acquire(Outcome.BUSY, prev);
            Thread.sleep(50);
        }
    }

    /** Успешно обработано (и не ERRIN): помечаем DONE, TTL = doneTtlSec. */
    public static void complete(String key, long queueId, Long linkQueueId) {
        try {
            map.set(key, new Entry(State.DONE, queueId, linkQueueId), doneTtlSec, TimeUnit.SECONDS);
        } catch (Exception e) {
            log.error("[{}] idempotency IdempotencyService.complete failed: {}", queueId, e.getMessage());
        }
    }

    /** Обработка не удалась / прикладная ошибка - снять свой IN_PROGRESS, клиент может повторить. */
    public static void release(String key, long queueId) {
        try {
            Entry e = map.get(key);
            if (e != null && e.state() == State.IN_PROGRESS && e.ownerQueueId() == queueId) map.delete(key);
        } catch (Exception e) {
            log.error("[{}] idempotency IdempotencyService.release failed: {}", queueId, e.getMessage());
        }
    }

    /** Запись DONE устарела (ответа в БД уже нет) - удалить безусловно. */
    public static void invalidate(String key) {
        try { map.delete(key); } catch (Exception e) { log.error("idempotency IdempotencyService.invalidate failed: {}", e.getMessage()); }
    }
}
