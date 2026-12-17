import json
import os
import sqlite3
import sys
import time
import pika

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from env_loader import carregar_env

carregar_env()

DB_PATH = os.getenv('DB_PATH', 'ecommerce.db')
RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
RABBITMQ_USER = os.getenv('RABBITMQ_USER', '')
RABBITMQ_PASS = os.getenv('RABBITMQ_PASS', '')
EXCHANGE_NAME = 'pedidos_criados'
QUEUE_NAME = 'fila_estoque'


def atualizar_status_pedido(pedido_id: int, novo_status: str) -> None:
    conn = sqlite3.connect(DB_PATH, timeout=10)
    try:
        conn.execute('PRAGMA foreign_keys = ON;')
        conn.execute(
            "UPDATE pedidos SET status = ? WHERE id = ? AND status != 'Enviado'",
            (novo_status, pedido_id)
        )
        conn.commit()
    finally:
        conn.close()


def processar_estoque(ch, method, _properties, body):
    try:
        dados = json.loads(body.decode('utf-8'))
        pedido_id = int(dados['pedido_id'])
        itens = dados.get('itens', [])
    except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
        print(f"[ERRO Estoque] Mensagem inválida descartada: {exc}")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return

    resumo_mudas = ', '.join(f"{i.get('quantidade', 0)}x {i.get('nome', 'Muda')}" for i in itens)
    print(f"\n[Estoque] Ordem de separação recebida - Pedido #{pedido_id}")
    print(f"[Estoque] Itens a separar: {resumo_mudas}")

    try:
        atualizar_status_pedido(pedido_id, 'Em separação')
        print(f"[Estoque] Pedido #{pedido_id} -> Status confirmado: Em separação")
        ch.basic_ack(delivery_tag=method.delivery_tag)
    except sqlite3.Error as exc:
        print(f"[ERRO Estoque] Falha no SQLite ao atualizar Pedido #{pedido_id}: {exc}")
        time.sleep(2)
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)


def iniciar_worker_estoque():
    while True:
        connection = None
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

        except (pika.exceptions.AMQPError, OSError) as exc:
            print(f"[AVISO Estoque] Conexão RabbitMQ indisponível ({exc}). Tentando novamente em 3s.")
            time.sleep(3)
        except KeyboardInterrupt:
            print("\n[*] Worker Estoque encerrado.")
            break
        finally:
            if connection and connection.is_open:
                try:
                    connection.close()
                except Exception:
                    pass


if __name__ == '__main__':
    iniciar_worker_estoque()
