# RabbitMQ with the delayed message exchange plugin. Its 4.2.0 release does
# not load on RabbitMQ 4.3, so this reference broker runs 4.2.
FROM rabbitmq:4.2-management
ADD --chmod=644 https://github.com/rabbitmq/rabbitmq-delayed-message-exchange/releases/download/v4.2.0/rabbitmq_delayed_message_exchange-4.2.0.ez /opt/rabbitmq/plugins/
RUN rabbitmq-plugins enable --offline rabbitmq_delayed_message_exchange
