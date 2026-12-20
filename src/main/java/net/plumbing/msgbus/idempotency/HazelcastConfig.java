package net.plumbing.msgbus.idempotency;

import com.hazelcast.config.Config;
import com.hazelcast.config.EvictionPolicy;
import com.hazelcast.config.MapConfig;
import com.hazelcast.config.MaxSizePolicy;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;

/**
 * Один встроенный (embedded) экземпляр Hazelcast в приложении. Без Spring-аннотаций.
 *
 * Использование при старте приложения (значения - из вашего ApplicationProperties):
 *     HazelcastInstance hz = HazelcastConfig.createInstance("msgbus", 100_000);
 *     IdempotencyService.init(hz, 120, 3600, 30_000);
 *
 * Особенности:
 *  - кластер из одного члена: backup не нужен (хранить копию негде), поиск соседей выключен;
 *  - данные лежат в куче приложения и теряются при перезапуске (дубликат после рестарта обработается заново);
 *  - срок жизни записей задаёт IdempotencyService (TTL в putIfAbsent / set),
 *    maxEntriesPerNode - страховка от переполнения кучи, если TTL окажется слишком большим.
 *
 * Если позже понадобится второй узел или отдельный Hazelcast-сервер - сетевую часть ниже и backupCount пересмотреть.
 */
public final class HazelcastConfig {
    private HazelcastConfig() {}

    /**
     * @param clusterName       имя кластера
     * @param maxEntriesPerNode предельное число записей в карте (одна запись ~ 200 байт: ключ 32 символа + маркер);
     *                          подбирать по: (запросов в секунду) * doneTtlSec * запас, и по доступной куче
     */
    public static HazelcastInstance createInstance(String clusterName, int maxEntriesPerNode) {
        Config cfg = new Config();
        cfg.setClusterName(clusterName);

        // Кластер из одного члена: запрещаем любой поиск соседей, чтобы другой процесс в той же сети
        // с тем же именем кластера не присоединился к нашему и не получил часть данных.
        cfg.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        cfg.getNetworkConfig().getJoin().getTcpIpConfig().setEnabled(false);
        cfg.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        cfg.getNetworkConfig().setPort(5701);
        cfg.getNetworkConfig().setPortAutoIncrement(true);
        cfg.setProperty("hazelcast.socket.bind.any", "false");
        cfg.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1"); // слушаем только loopback

        MapConfig mc = new MapConfig(IdempotencyService.MAP_NAME);
        mc.setBackupCount(0);                         // копию хранить негде (один член)
        mc.setAsyncBackupCount(0);
        mc.getEvictionConfig()
                .setEvictionPolicy(EvictionPolicy.LRU)      // при достижении лимита вытесняем давно не используемые
                .setMaxSizePolicy(MaxSizePolicy.PER_NODE)
                .setSize(maxEntriesPerNode);
        cfg.addMapConfig(mc);

        return Hazelcast.newHazelcastInstance(cfg);
    }
}
