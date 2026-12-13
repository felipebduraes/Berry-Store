
import json
import os
import re
import time
import pika
import requests

RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
RABBITMQ_USER = os.getenv('RABBITMQ_USER', 'berrygarden')
RABBITMQ_PASS = os.getenv('RABBITMQ_PASS', 'juliana30')
EXCHANGE_NAME = 'pedidos_criados'
QUEUE_NAME = 'fila_notificacao'

WHATSAPP_API_URL = os.getenv('WHATSAPP_API_URL', '')
WHATSAPP_API_KEY = os.getenv('WHATSAPP_API_KEY', '')

CHAVE_PIX = "(38) 99997-5884"
TITULAR_PIX = "Juliana Gonçalves Ferreira Brito Durães"


def formatar_telefone_br(telefone: str) -> str:
    digitos = re.sub(r'\D', '', telefone or '')
    if digitos and not digitos.startswith('55'):
        digitos = f'55{digitos}'
    return digitos


def enviar_whatsapp(telefone: str, mensagem: str) -> bool:
    numero_formatado = formatar_telefone_br(telefone)
    if not numero_formatado:
        print("[Notificação] Telefone inválido, envio ignorado.")
        return False

    if not WHATSAPP_API_URL or not WHATSAPP_API_KEY:
        print(f"[Notificação - Modo Preview] Para: +{numero_formatado}\n{mensagem}")
        return False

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
            return True
        print(f"[ERRO WhatsApp] Status {resp.status_code}: {resp.text}")
        return False
    except requests.RequestException as exc:
        print(f"[ERRO WhatsApp] Falha de conexão com a API: {exc}")
        return False


def processar_notificacao(ch, method, properties, body):
    dados = json.loads(body.decode('utf-8'))
    pedido_id = dados['pedido_id']
    cliente = dados['cliente_nome']
    telefone = dados.get('cliente_telefone', '')
    total = dados['total']
    itens = dados.get('itens', [])

    lista_mudas = '\n'.join(f"• {i['quantidade']}x {i['nome']}" for i in itens)
    valor_formatado = f"{total:.2f}".replace('.', ',')

    mensagem = (
        f"🌱 *Berry Garden - Pedido Confirmado!*\n\n"
        f"Olá, *{cliente}*! Recebemos o seu pedido e suas mudas já estão em separação no nosso viveiro.\n\n"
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
    enviar_whatsapp(telefone, mensagem)

    ch.basic_ack(delivery_tag=method.delivery_tag)


def iniciar_worker_notificacao():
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
            channel.basic_consume(queue=QUEUE_NAME, on_message_callback=processar_notificacao)

            print(f"[*] Worker NOTIFICAÇÃO conectado ({RABBITMQ_HOST}) ouvindo '{QUEUE_NAME}'...")
            channel.start_consuming()

        except pika.exceptions.AMQPConnectionError:
            print("[AVISO Notificação] Aguardando RabbitMQ... tentando novamente em 3s.")
            time.sleep(3)
        except KeyboardInterrupt:
            print("\n[*] Worker Notificação encerrado.")
            break


if __name__ == '__main__':
    iniciar_worker_notificacao()
