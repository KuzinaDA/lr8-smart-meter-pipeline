import logging


def check_kafka_message(message):
    val = message.value()
    if val:
        logging.info(f'Got Kafka signal: partition={message.partition()}, offset={message.offset()}')
        return True
    return False


def process_consumed_batch(message):
    raw_val = message.value().decode('utf-8', errors='replace')
    logging.info(f'[Consumed] offset={message.offset()} | preview={raw_val[:120]}')
