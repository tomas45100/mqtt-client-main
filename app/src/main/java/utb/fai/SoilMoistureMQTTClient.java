package utb.fai;

import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import utb.fai.API.HumiditySensor;
import utb.fai.API.IrrigationSystem;
import utb.fai.Types.FaultType;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Trida MQTT klienta pro mereni vhlkosti pudy a rizeni zavlazovaciho systemu. 
 * 
 * V teto tride implementuje MQTT klienta
 */
public class SoilMoistureMQTTClient {

    // MQTT klient pro komunikaci s brokerem
    private MqttClient client;

    // API pro senzory a zavlazovaci system
    private HumiditySensor humiditySensor;
    private IrrigationSystem irrigationSystem;

    private static final String BROKER_URL = "tcp://localhost:1883";
    private static final String INPUT_TOPIC = "topic/device1/in";
    private static final String OUTPUT_TOPIC = "topic/device1/out";

    private final ScheduledExecutorService executor =
            Executors.newSingleThreadScheduledExecutor();
    private ScheduledFuture<?> irrigationTimer;
    private long irrigationTimerGeneration;
    private boolean humidityUpdatesScheduled;

    /**
     * Vytvori instacni tridy MQTT klienta pro mereni vhlkosti pudy a rizeni
     * zavlazovaciho systemu
     * 
     * @param sensor     Senzor vlhkosti
     * @param irrigation Zarizeni pro zavlahu pudy
     */
    public SoilMoistureMQTTClient(HumiditySensor sensor, IrrigationSystem irrigation) {
        this.humiditySensor = sensor;
        this.irrigationSystem = irrigation;
    }

    /**
     * Metoda pro spusteni klienta
     */
    public void start() {
        try {
            client = new MqttClient(
                    BROKER_URL,
                    MqttClient.generateClientId()
            );

            MqttConnectOptions options = new MqttConnectOptions();
            options.setCleanSession(true);
            options.setAutomaticReconnect(true);

            client.setCallback(new MqttCallbackExtended() {
                @Override
                public void connectComplete(boolean reconnect, String serverURI) {
                    try {
                        client.subscribe(INPUT_TOPIC, 1);
                        publishHumidity();
                        scheduleHumidityUpdates();
                    } catch (MqttException e) {
                        System.err.println("MQTT subscribe/publish failed: " + e.getMessage());
                    }
                }

                @Override
                public void connectionLost(Throwable cause) {
                    System.err.println("MQTT connection lost: " + cause);
                }

                @Override
                public void messageArrived(String topic, MqttMessage message) {
                    String command = new String(
                            message.getPayload(),
                            java.nio.charset.StandardCharsets.UTF_8
                    ).trim();

                    switch (command) {
                        case "get-humidity":
                            publishHumidity();
                            break;
                        case "get-status":
                            publishStatus();
                            break;
                        case "start-irrigation":
                            startIrrigation();
                            break;
                        case "stop-irrigation":
                            stopIrrigation();
                            break;
                        default:
                            break;
                    }
                }

                @Override
                public void deliveryComplete(IMqttDeliveryToken token) {
                }
            });

            client.connect(options);
        } catch (MqttException e) {
            throw new IllegalStateException("Unable to connect MQTT client", e);
        }
    }

    private void scheduleHumidityUpdates() {
        synchronized (this) {
            if (humidityUpdatesScheduled) {
                return;
            }
            humidityUpdatesScheduled = true;
            executor.scheduleAtFixedRate(this::publishHumidity, 10, 10, TimeUnit.SECONDS);
        }
    }

    private void publishHumidity() {
        if (humiditySensor.hasFault()) {
            publishFault(FaultType.HUMIDITY_SENSOR_FAULT);
            return;
        }

        float value = humiditySensor.readRAWValue();
        if (humiditySensor.hasFault() || value < 0) {
            publishFault(FaultType.HUMIDITY_SENSOR_FAULT);
            return;
        }

        publish("humidity;" + Float.toString(value));
    }

    private void publishStatus() {
        synchronized (irrigationSystem) {
            boolean active = irrigationSystem.isActive();
            publish(active
                    ? "status;irrigation_on"
                    : "status;irrigation_off");
        }
    }

    private void startIrrigation() {
        synchronized (irrigationSystem) {
            if (irrigationSystem.hasFault()) {
                publishFault(FaultType.IRRIGATION_SYSTEM_FAULT);
                return;
            }

            boolean wasActive = irrigationSystem.isActive();
            if (!wasActive) {
                irrigationSystem.activate();
                if (irrigationSystem.hasFault()) {
                    publishFault(FaultType.IRRIGATION_SYSTEM_FAULT);
                    return;
                }
                if (!irrigationSystem.isActive()) {
                    return;
                }
            }

            publish("status;irrigation_on");
            resetIrrigationTimer();
        }
    }

    private void stopIrrigation() {
        synchronized (irrigationSystem) {
            if (irrigationSystem.hasFault()) {
                publishFault(FaultType.IRRIGATION_SYSTEM_FAULT);
                return;
            }

            boolean wasActive = irrigationSystem.isActive();
            if (wasActive) {
                irrigationSystem.deactivate();
                if (irrigationSystem.hasFault()) {
                    publishFault(FaultType.IRRIGATION_SYSTEM_FAULT);
                    return;
                }
                if (irrigationSystem.isActive()) {
                    return;
                }
            }

            cancelIrrigationTimer();
            publish("status;irrigation_off");
        }
    }

    private void resetIrrigationTimer() {
        cancelIrrigationTimer();
        irrigationTimerGeneration++;
        final long generation = irrigationTimerGeneration;

        irrigationTimer = executor.schedule(() -> {
            synchronized (irrigationSystem) {
                if (generation != irrigationTimerGeneration
                        || !irrigationSystem.isActive()) {
                    return;
                }

                irrigationSystem.deactivate();
                if (irrigationSystem.hasFault()) {
                    publishFault(FaultType.IRRIGATION_SYSTEM_FAULT);
                    return;
                }
                if (!irrigationSystem.isActive()) {
                    publish("status;irrigation_off");
                }
            }
        }, 30, TimeUnit.SECONDS);
    }

    private void cancelIrrigationTimer() {
        irrigationTimerGeneration++;
        if (irrigationTimer != null) {
            irrigationTimer.cancel(false);
            irrigationTimer = null;
        }
    }

    private void publishFault(FaultType faultType) {
        publish("fault;" + faultType);
    }

    private void publish(String payload) {
        if (client == null || !client.isConnected()) {
            return;
        }

        try {
            MqttMessage message = new MqttMessage(payload.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            message.setQos(1);
            client.publish(OUTPUT_TOPIC, message);
        } catch (MqttException e) {
            System.err.println("MQTT publish failed: " + e.getMessage());
        }
    }
}
