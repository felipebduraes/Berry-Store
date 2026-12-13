
import json
import os
import sqlite3
import time
import pika

DB_PATH = os.getenv('DB_PATH', 'ecommerce.db')
RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
RABBITMQ_USER = os.getenv('RABBITMQ_USER', 'berrygarden')
RABBITMQ_PASS = os.getenv('RABBITMQ_PASS', 'juliana30')
EXCHANGE_NAME = 'pedidos_criados'
QUEUE_NAME = 'fila_estoque'


def atualizar_status_pedido(pedido_id: int, novo_status: str) -> None:
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.execute('PRAGMA journal_mode=WAL;')
    conn.execute(
        'UPDATE pedidos SET status = ? WHERE id = ?',
        (novo_status, pedido_id)
    )
    conn.commit()
    conn.close()


def processar_estoque(ch, method, properties, body):
    dados = json.loads(body.decode('utf-8'))
    pedido_id = dados['pedido_id']
    itens = dados.get('itens', [])

    resumo_mudas = ', '.join(f"{i['quantidade']}x {i['nome']}" for i in itens)
    print(f"\n[Estoque] Ordem de separação recebida - Pedido #{pedido_id}")
    print(f"[Estoque] Itens a separar: {resumo_mudas}")

    time.sleep(3)
    atualizar_status_pedido(pedido_id, 'Em Separação')
    print(f"[Estoque] Pedido #{pedido_id} -> Status atualizado para: Em Separação")

    ch.basic_ack(delivery_tag=method.delivery_tag)


def iniciar_worker_estoque():
    while True:
        try:
            credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(
                    host=RABBITMQ_HOST,
                    credentials=credentials,
                    heartbeat=60
                )
            )
            channel = connection.channel()
            channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type='fanout', durable=True)
            channel.queue_declare(queue=QUEUE_NAME, durable=True)
            channel.queue_bind(exchange=EXCHANGE_NAME, queue=QUEUE_NAME)
            channel.basic_qos(prefetch_count=1)
            channel.basic_consume(queue=QUEUE_NAME, on_message_callback=processar_estoque)

            print(f"[*] Worker ESTOQUE conectado ({RABBITMQ_HOST}) ouvindo '{QUEUE_NAME}'...")
            channel.start_consuming()

        except pika.exceptions.AMQPConnectionError:
            print("[AVISO Estoque] Aguardando RabbitMQ... tentando novamente em 3s.")
            time.sleep(3)
        except KeyboardInterrupt:
            print("\n[*] Worker Estoque encerrado.")
            break


if __name__ == '__main__':
    iniciar_worker_estoque()
