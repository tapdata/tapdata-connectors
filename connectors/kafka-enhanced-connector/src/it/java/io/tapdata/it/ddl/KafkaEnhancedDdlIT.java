package io.tapdata.it.ddl;

import io.tapdata.it.numberrule.KafkaItSupport;
import io.tapdata.kafka.KafkaEnhancedConnector;
import io.tapdata.kafka.KafkaEnhancedCoreConnector;

public class KafkaEnhancedDdlIT extends KafkaSchemaDdlIT {
    @Override
    protected KafkaEnhancedCoreConnector connector() {
        return new KafkaEnhancedConnector();
    }

    @Override
    protected String localKafkaSetting(String key) {
        return switch (key) {
            case "brokers" -> KafkaItSupport.localConnectionSetting("clusterURI");
            case "registry" -> KafkaItSupport.localConnectionSetting("schemaRegisterUrl");
            default -> super.localKafkaSetting(key);
        };
    }
}
