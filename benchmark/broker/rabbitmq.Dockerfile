# The broker under test is chosen with BROKER (rabbitmq or bunnymq): each
# value names one of these files. Both get the same configuration files.
ARG RABBITMQ_IMAGE=rabbitmq:4.3.8-management
FROM ${RABBITMQ_IMAGE}
