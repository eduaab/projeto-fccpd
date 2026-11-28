package br.com.cem.fccpd.monitoria.analytics.config;

import br.com.cem.fccpd.monitoria.events.AmqpConstants;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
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
    public Queue analyticsQueue() {
        return QueueBuilder.durable(AmqpConstants.QUEUE_ANALYTICS).build();
    }

    @Bean
    public Binding bindingAnalytics(Queue analyticsQueue, TopicExchange eventosExchange) {
        return BindingBuilder.bind(analyticsQueue)
                .to(eventosExchange)
                .with(AmqpConstants.ROUTING_KEY_TODOS_AGENDAMENTOS);
    }

    @Bean
    public Jackson2JsonMessageConverter jackson2JsonMessageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            ConnectionFactory connectionFactory,
            Jackson2JsonMessageConverter converter) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(converter);
        factory.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        factory.setPrefetchCount(20);
        factory.setDefaultRequeueRejected(false);
        return factory;
    }
}
