import json
import os
import re
import sys
import time
import pika
import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from env_loader import carregar_env

carregar_env()

RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
RABBITMQ_USER = os.getenv('RABBITMQ_USER', '')
RABBITMQ_PASS = os.getenv('RABBITMQ_PASS', '')
EXCHANGE_NAME = 'pedidos_criados'
QUEUE_NAME = 'fila_notificacao'

WHATSAPP_API_URL = os.getenv('WHATSAPP_API_URL', '')
WHATSAPP_API_KEY = os.getenv('WHATSAPP_API_KEY', '')

CHAVE_PIX = os.getenv('CHAVE_PIX', '(38) 99997-5884')
TITULAR_PIX = os.getenv('TITULAR_PIX', 'Juliana Gonçalves Ferreira Brito Durães')


def formatar_telefone_br(telefone: str) -> str:
    digitos = re.sub(r'\D', '', telefone or '')
    if digitos and not digitos.startswith('55'):
        digitos = f'55{digitos}'
    return digitos


def enviar_whatsapp(telefone: str, mensagem: str) -> str:
    """Envia mensagem via Evolution API. Retorna 'enviado', 'preview', 'invalido' ou 'falha_temporaria'."""
    numero_formatado = formatar_telefone_br(telefone)
    if not numero_formatado:
        print("[Notificação] Telefone inválido, envio ignorado.")
        return 'invalido'

    if not WHATSAPP_API_URL or not WHATSAPP_API_KEY:
        print(f"[Notificação - Modo Preview] Para: +{numero_formatado}\n{mensagem}")
        return 'preview'

    headers = {
        'Content-Type': 'application/json',
        'apikey': WHATSAPP_API_KEY
    }
    payload = {
        'number': numero_formatado,
        'text': mensagem
    }

    try:
        resp = requests.post(WHATSAPP_API_URL, json=payload, headers=headers, timeout=10)
        if resp.status_code in (200, 201):
            print(f"[Notificação] WhatsApp enviado com sucesso para +{numero_formatado}!")
            return 'enviado'
        if 400 <= resp.status_code < 500 and resp.status_code != 429:
            print(f"[ERRO WhatsApp] Erro permanente {resp.status_code}: {resp.text}")
            return 'invalido'
        print(f"[ERRO WhatsApp] Status temporário {resp.status_code}: {resp.text}")
        return 'falha_temporaria'
    except requests.RequestException as exc:
        print(f"[ERRO WhatsApp] Falha de conexão com a API: {exc}")
        return 'falha_temporaria'


def processar_notificacao(ch, method, _properties, body):
    try:
        dados = json.loads(body.decode('utf-8'))
        pedido_id = int(dados['pedido_id'])
        cliente = dados['cliente_nome']
        telefone = dados.get('cliente_telefone', '')
        total = float(dados['total'])
        itens = dados.get('itens', [])
    except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
        print(f"[ERRO Notificação] Mensagem inválida descartada: {exc}")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return

    lista_mudas = '\n'.join(f"• {i.get('quantidade', 0)}x {i.get('nome', 'Muda')}" for i in itens)
    valor_formatado = f"{total:.2f}".replace('.', ',')

    mensagem = (
        f"🌱 *Berry Garden - Pedido Confirmado!*\n\n"
        f"Olá, *{cliente}*! Recebemos o seu pedido #{pedido_id} e suas mudas já estão em separação no nosso viveiro.\n\n"
        f"*Resumo das mudas:*\n{lista_mudas}\n\n"
        f"*Valor Total:* R$ {valor_formatado}\n\n"
        f"💳 *Pagamento via Pix:*\n"
        f"• *Chave (Telefone):* {CHAVE_PIX}\n"
        f"• *Nome:* {TITULAR_PIX}\n\n"
        f"Por favor, responda esta mensagem enviando:\n"
        f"1️⃣ O *comprovante do Pix*\n"
        f"2️⃣ O seu *endereço completo* para realizarmos a entrega! 🚚🌿"
    )

    print(f"\n[Notificação] Processando WhatsApp do Pedido #{pedido_id} para {cliente} ({telefone})...")
    resultado = enviar_whatsapp(telefone, mensagem)

    if resultado == 'falha_temporaria':
        print(f"[AVISO Notificação] Reenfileirando Pedido #{pedido_id} para nova tentativa em 5s...")
        time.sleep(5)
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
        return

    ch.basic_ack(delivery_tag=method.delivery_tag)


def iniciar_worker_notificacao():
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
            channel.basic_consume(queue=QUEUE_NAME, on_message_callback=processar_notificacao)

            print(f"[*] Worker NOTIFICAÇÃO conectado ({RABBITMQ_HOST}) ouvindo '{QUEUE_NAME}'...")
            channel.start_consuming()

        except (pika.exceptions.AMQPError, OSError) as exc:
            print(f"[AVISO Notificação] Conexão RabbitMQ indisponível ({exc}). Tentando novamente em 3s.")
            time.sleep(3)
        except KeyboardInterrupt:
            print("\n[*] Worker Notificação encerrado.")
            break
        finally:
            if connection and connection.is_open:
                try:
                    connection.close()
                except Exception:
                    pass


if __name__ == '__main__':
    iniciar_worker_notificacao()
