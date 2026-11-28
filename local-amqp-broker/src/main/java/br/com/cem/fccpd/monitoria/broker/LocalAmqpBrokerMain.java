package br.com.cem.fccpd.monitoria.broker;

import org.apache.qpid.server.SystemLauncher;

import java.io.File;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/**
 * Broker AMQP 0-9-1 standalone (Apache Qpid Broker-J com persistência Derby em disco)
 * para execução local sem Docker, mantendo compatibilidade total com Spring AMQP / RabbitTemplate.
 */
public class LocalAmqpBrokerMain {

    public static void main(String[] args) throws Exception {
        String port = System.getProperty("amqp.port",
                System.getenv().getOrDefault("AMQP_PORT", "5672"));
        String workDirPath = System.getProperty("amqp.workDir",
                System.getenv().getOrDefault("AMQP_WORK_DIR", ".local-runtime/amqp-store"));

        File workDir = new File(workDirPath);
        if (!workDir.exists() && !workDir.mkdirs()) {
            throw new IllegalStateException("Não foi possível criar diretório do broker AMQP: " + workDir.getAbsolutePath());
        }

        System.setProperty("qpid.amqp_port", port);
        System.setProperty("qpid.work_dir", workDir.getAbsolutePath());

        File initialConfigFile = new File(workDir, "initial-config.json");
        try (InputStream in = LocalAmqpBrokerMain.class.getResourceAsStream("/qpid-initial-config.json")) {
            if (in == null) {
                throw new IllegalStateException("Arquivo qpid-initial-config.json não encontrado no classpath.");
            }
            Files.copy(in, initialConfigFile.toPath(), StandardCopyOption.REPLACE_EXISTING);
        }

        File sysPropsFile = new File(workDir, "system.properties");
        if (!sysPropsFile.exists()) {
            Files.writeString(sysPropsFile.toPath(), "");
        }

        Map<String, Object> attributes = new HashMap<>();
        attributes.put("type", "JSON");
        attributes.put("storePath", new File(workDir, "broker-config.json").getAbsolutePath());
        attributes.put("initialConfigurationLocation", initialConfigFile.toURI().toURL().toExternalForm());
        attributes.put("initialSystemPropertiesLocation", sysPropsFile.toURI().toURL().toExternalForm());
        attributes.put("startupLoggedToSystemOut", true);

        SystemLauncher launcher = new SystemLauncher();
        launcher.startup(attributes);

        System.out.printf("[LOCAL-AMQP-BROKER] AMQP 0-9-1 iniciado na porta %s (store=%s)%n",
                port, workDir.getAbsolutePath());

        CountDownLatch keepAlive = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("[LOCAL-AMQP-BROKER] Encerrando broker AMQP graciosamente...");
            launcher.shutdown();
            keepAlive.countDown();
        }));
        keepAlive.await();
    }
}
