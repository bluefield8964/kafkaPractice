package lab.commerce.kafka;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.InvalidPartitionsException;

final class TopicAdminLab {
    static void run() throws Exception {
        String topic = "lab.admin." + UUID.randomUUID();
        var resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        String bootstrap = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092");
        try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1)
                    .configs(Map.of("cleanup.policy", "delete", "retention.ms", "3600000"))))
                    .all().get(15, TimeUnit.SECONDS);
            try {
                verify(admin, resource, 2, "delete");
                admin.incrementalAlterConfigs(Map.of(resource, List.of(
                        new AlterConfigOp(new ConfigEntry("cleanup.policy", "compact"), AlterConfigOp.OpType.SET))))
                        .all().get(15, TimeUnit.SECONDS);
                admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(4)))
                        .all().get(15, TimeUnit.SECONDS);
                verify(admin, resource, 4, "compact");
                try {
                    admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(2)))
                            .all().get(15, TimeUnit.SECONDS);
                    throw new IllegalStateException("Broker accepted partition shrink");
                } catch (ExecutionException e) {
                    if (!(e.getCause() instanceof InvalidPartitionsException)) {
                        throw e;
                    }
                }
                verify(admin, resource, 4, "compact");
                System.out.println("Topic Admin verified: 2 -> 4 partitions, shrink rejected, delete -> compact, retention unchanged");
            } finally {
                admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
            }
        }
    }

    private static void verify(Admin admin, ConfigResource resource, int partitions, String cleanup) throws Exception {
        var description = admin.describeTopics(List.of(resource.name())).allTopicNames()
                .get(15, TimeUnit.SECONDS).get(resource.name());
        var config = admin.describeConfigs(List.of(resource)).all()
                .get(15, TimeUnit.SECONDS).get(resource);
        if (description.partitions().size() != partitions
                || description.partitions().stream().anyMatch(partition -> partition.replicas().size() != 1)
                || !cleanup.equals(config.get("cleanup.policy").value())
                || !"3600000".equals(config.get("retention.ms").value())) {
            throw new IllegalStateException("Unexpected topic state: " + description + ", " + config);
        }
    }
}
