package br.com.cem.fccpd.monitoria.agendamento.config;

import br.com.cem.fccpd.monitoria.events.AmqpConstants;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class AmqpConfig {

    @Bean
    public TopicExchange eventosExchange() {
        return ExchangeBuilder.topicExchange(AmqpConstants.EXCHANGE_EVENTOS)
                .durable(true)
                .build();
    }

    @Bean
    public DirectExchange dlxExchange() {
        return ExchangeBuilder.directExchange(AmqpConstants.EXCHANGE_DLX)
                .durable(true)
                .build();
    }

    @Bean
    public Queue notificacoesQueue() {
        return QueueBuilder.durable(AmqpConstants.QUEUE_NOTIFICACOES).build();
    }

    @Bean
    public Queue analyticsQueue() {
        return QueueBuilder.durable(AmqpConstants.QUEUE_ANALYTICS).build();
    }

    @Bean
    public Queue notificacoesDlq() {
        return QueueBuilder.durable(AmqpConstants.QUEUE_NOTIFICACOES_DLQ).build();
    }

    @Bean
    public Queue analyticsDlq() {
        return QueueBuilder.durable(AmqpConstants.QUEUE_ANALYTICS_DLQ).build();
    }

    @Bean
    public Binding bindingNotificacoes(Queue notificacoesQueue, TopicExchange eventosExchange) {
        return BindingBuilder.bind(notificacoesQueue)
                .to(eventosExchange)
                .with(AmqpConstants.ROUTING_KEY_TODOS_AGENDAMENTOS);
    }

    @Bean
    public Binding bindingAnalytics(Queue analyticsQueue, TopicExchange eventosExchange) {
        return BindingBuilder.bind(analyticsQueue)
                .to(eventosExchange)
                .with(AmqpConstants.ROUTING_KEY_TODOS_AGENDAMENTOS);
    }

    @Bean
    public Binding bindingNotificacoesDlq(Queue notificacoesDlq, DirectExchange dlxExchange) {
        return BindingBuilder.bind(notificacoesDlq)
                .to(dlxExchange)
                .with(AmqpConstants.ROUTING_KEY_NOTIFICACOES_DLQ);
    }

    @Bean
    public Binding bindingAnalyticsDlq(Queue analyticsDlq, DirectExchange dlxExchange) {
        return BindingBuilder.bind(analyticsDlq)
                .to(dlxExchange)
                .with(AmqpConstants.ROUTING_KEY_ANALYTICS_DLQ);
    }

    @Bean
    public Jackson2JsonMessageConverter jackson2JsonMessageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    @Bean
    public RabbitTemplate rabbitTemplate(
            ConnectionFactory connectionFactory,
            Jackson2JsonMessageConverter converter,
            @Value("${app.amqp.transacted:true}") boolean channelTransacted) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(converter);
        // Em modo local (Qpid AMQP 0-9-1), usa transação padrão tx.select/tx.commit.
        // Em modo docker (RabbitMQ), usa publisher-confirm-type=correlated.
        template.setChannelTransacted(channelTransacted);
        return template;
    }
}
