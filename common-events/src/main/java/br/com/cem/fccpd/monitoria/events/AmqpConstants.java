package br.com.cem.fccpd.monitoria.events;

/**
 * Constantes compartilhadas de topologia AMQP 0-9-1 entre produtores e consumidores.
 * Compatível com RabbitMQ (Docker) e Apache Qpid Broker-J (execução local nativa).
 */
public final class AmqpConstants {

    private AmqpConstants() {
    }

    public static final String EXCHANGE_EVENTOS = "monitoria.eventos";
    public static final String EXCHANGE_DLX = "monitoria.dlx";

    public static final String QUEUE_NOTIFICACOES = "monitoria.notificacoes.queue";
    public static final String QUEUE_ANALYTICS = "monitoria.analytics.queue";

    public static final String QUEUE_NOTIFICACOES_DLQ = "monitoria.notificacoes.dlq";
    public static final String QUEUE_ANALYTICS_DLQ = "monitoria.analytics.dlq";

    public static final String ROUTING_KEY_TODOS_AGENDAMENTOS = "agendamento.#";
    public static final String ROUTING_KEY_AGENDAMENTO_CONFIRMADO = "agendamento.confirmado";
    public static final String ROUTING_KEY_AGENDAMENTO_CANCELADO = "agendamento.cancelado";

    public static final String ROUTING_KEY_NOTIFICACOES_DLQ = "notificacoes.dlq";
    public static final String ROUTING_KEY_ANALYTICS_DLQ = "analytics.dlq";

    public static final String TIPO_AGENDAMENTO_CONFIRMADO = "AGENDAMENTO_CONFIRMADO";
    public static final String TIPO_AGENDAMENTO_CANCELADO = "AGENDAMENTO_CANCELADO";
}
