import hmac
import json
import logging
import os
import re
import secrets
import sqlite3
import threading
import time
import uuid
from collections import defaultdict
from flask import Flask, jsonify, redirect, render_template, request, session, url_for
from werkzeug.exceptions import RequestEntityTooLarge
from werkzeug.utils import secure_filename

from env_loader import carregar_env
from init_db import garantir_schema

carregar_env()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s'
)
logger = logging.getLogger('berry-store')

RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
RABBITMQ_USER = os.getenv('RABBITMQ_USER', '')
RABBITMQ_PASS = os.getenv('RABBITMQ_PASS', '')
ADMIN_PASSWORD = os.getenv('ADMIN_PASSWORD', '')
TRUST_PROXY = os.getenv('TRUST_PROXY', 'false').lower() == 'true'

try:
    import pika
except ImportError:
    pika = None

app = Flask(__name__)
_env_secret_key = os.getenv('SECRET_KEY')
if not _env_secret_key:
    logger.warning('SECRET_KEY não definida no ambiente; usando chave temporária (sessões serão perdidas ao reiniciar).')
app.secret_key = _env_secret_key or secrets.token_hex(32)
app.config['MAX_CONTENT_LENGTH'] = 5 * 1024 * 1024  # 5 MB
app.config['SESSION_COOKIE_HTTPONLY'] = True
app.config['SESSION_COOKIE_SAMESITE'] = 'Lax'

DB_PATH = os.getenv('DB_PATH', 'ecommerce.db')
UPLOAD_FOLDER = os.path.join(app.root_path, 'static', 'uploads')
ALLOWED_EXTENSIONS = {'png', 'jpg', 'jpeg', 'webp', 'gif'}
os.makedirs(UPLOAD_FOLDER, exist_ok=True)
app.config['UPLOAD_FOLDER'] = UPLOAD_FOLDER

EMAIL_REGEX = re.compile(r'^[^@\s]+@[^@\s]+\.[^@\s]+$')
MAX_LOGIN_TENTATIVAS = 5
JANELA_BLOQUEIO_SEG = 300
_tentativas_login: dict[str, list[float]] = defaultdict(list)
_login_lock = threading.Lock()


def inicializar_banco() -> None:
    conn = sqlite3.connect(DB_PATH, timeout=10)
    try:
        garantir_schema(conn)
        conn.execute('UPDATE pedidos SET evento_publicado = 0 WHERE evento_publicado = 2')
        conn.commit()
    finally:
        conn.close()


inicializar_banco()


def get_db_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA foreign_keys = ON;')
    return conn


def get_csrf_token() -> str:
    token = session.get('csrf_token')
    if not token:
        token = secrets.token_urlsafe(32)
        session['csrf_token'] = token
    return token


def validar_csrf() -> bool:
    esperado = session.get('csrf_token', '')
    recebido = request.form.get('csrf_token', '')
    return bool(esperado and recebido and hmac.compare_digest(esperado, recebido))


def _ip_cliente() -> str:
    if TRUST_PROXY:
        cf_ip = request.headers.get('CF-Connecting-IP', '').strip()
        if cf_ip:
            return cf_ip
        encaminhado = request.headers.get('X-Forwarded-For', '')
        if encaminhado:
            return encaminhado.split(',')[0].strip()
    return request.remote_addr or 'unknown'


def _login_bloqueado(ip: str) -> bool:
    agora = time.time()
    with _login_lock:
        recentes = [t for t in _tentativas_login[ip] if agora - t < JANELA_BLOQUEIO_SEG]
        _tentativas_login[ip] = recentes
        return len(recentes) >= MAX_LOGIN_TENTATIVAS


def _registrar_falha_login(ip: str) -> None:
    with _login_lock:
        _tentativas_login[ip].append(time.time())


def _limpar_falhas_login(ip: str) -> None:
    with _login_lock:
        _tentativas_login.pop(ip, None)


def arquivo_permitido(filename: str) -> bool:
    return '.' in filename and filename.rsplit('.', 1)[1].lower() in ALLOWED_EXTENSIONS


def salvar_foto_muda(file_storage) -> str:
    if not file_storage or not file_storage.filename:
        return ''
    if not arquivo_permitido(file_storage.filename):
        raise ValueError('Formato de imagem inválido. Use PNG, JPG, JPEG, WEBP ou GIF.')
    ext = file_storage.filename.rsplit('.', 1)[1].lower()
    base_nome = secure_filename(file_storage.filename.rsplit('.', 1)[0]) or 'muda'
    nome_seguro = f"{uuid.uuid4().hex[:12]}_{base_nome}.{ext}"
    caminho_fisico = os.path.join(app.config['UPLOAD_FOLDER'], nome_seguro)
    file_storage.save(caminho_fisico)
    return f"/static/uploads/{nome_seguro}"


def remover_upload_se_orfao(conn: sqlite3.Connection, caminho_imagem: str) -> None:
    if not caminho_imagem or not caminho_imagem.startswith('/static/uploads/'):
        return
    uso = conn.execute(
        'SELECT COUNT(*) FROM produtos WHERE imagem = ?',
        (caminho_imagem,)
    ).fetchone()[0]
    if uso > 0:
        return
    nome_arquivo = os.path.basename(caminho_imagem)
    caminho_fisico = os.path.join(app.config['UPLOAD_FOLDER'], nome_arquivo)
    if os.path.isfile(caminho_fisico):
        try:
            os.remove(caminho_fisico)
        except OSError:
            pass


def publicar_evento_pedido(payload: dict) -> bool:
    """Publica o evento do pedido no exchange fanout do RabbitMQ."""
    if pika is None:
        return False
    connection = None
    try:
        credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(
                host=RABBITMQ_HOST,
                credentials=credentials,
                connection_attempts=1,
                retry_delay=0,
                socket_timeout=5
            )
        )
        channel = connection.channel()
        channel.exchange_declare(exchange='pedidos_criados', exchange_type='fanout', durable=True)
        channel.basic_publish(
            exchange='pedidos_criados',
            routing_key='',
            body=json.dumps(payload),
            properties=pika.BasicProperties(delivery_mode=2)
        )
        return True
    except Exception as exc:
        logger.warning('Broker RabbitMQ offline no momento (%s). Pedido mantido na fila outbox do SQLite.', exc)
        return False
    finally:
        if connection and connection.is_open:
            try:
                connection.close()
            except Exception:
                pass


def reenviar_eventos_pendentes() -> None:
    """Reenvia eventos de pedidos que falharam ao publicar no RabbitMQ (padrão Outbox)."""
    conn = get_db_connection()
    try:
        pendentes = conn.execute(
            '''SELECT id, cliente_nome, cliente_email, cliente_telefone, total, status
               FROM pedidos
               WHERE evento_publicado = 0
               ORDER BY id ASC
               LIMIT 20'''
        ).fetchall()
        if not pendentes:
            return

        for ped in pendentes:
            conn.execute('BEGIN IMMEDIATE')
            claim = conn.execute(
                'UPDATE pedidos SET evento_publicado = 2 WHERE id = ? AND evento_publicado = 0',
                (ped['id'],)
            )
            conn.commit()
            if claim.rowcount == 0:
                continue

            itens_rows = conn.execute(
                '''SELECT ip.produto_id, COALESCE(ip.produto_nome, pr.nome, 'Muda') AS nome,
                          ip.quantidade, ip.preco_unitario
                   FROM itens_pedido ip
                   LEFT JOIN produtos pr ON pr.id = ip.produto_id
                   WHERE ip.pedido_id = ?''',
                (ped['id'],)
            ).fetchall()

            evento = {
                'pedido_id': ped['id'],
                'cliente_nome': ped['cliente_nome'],
                'cliente_email': ped['cliente_email'],
                'cliente_telefone': ped['cliente_telefone'],
                'total': ped['total'],
                'status': ped['status'],
                'itens': [dict(i) for i in itens_rows]
            }
            if publicar_evento_pedido(evento):
                conn.execute('UPDATE pedidos SET evento_publicado = 1 WHERE id = ?', (ped['id'],))
                conn.commit()
            else:
                conn.execute('UPDATE pedidos SET evento_publicado = 0 WHERE id = ?', (ped['id'],))
                conn.commit()
                break
    except Exception as exc:
        logger.warning('Erro ao reenviar eventos pendentes do Outbox: %s', exc)
    finally:
        conn.close()


def _loop_outbox() -> None:
    while True:
        time.sleep(15)
        reenviar_eventos_pendentes()


_outbox_thread = threading.Thread(target=_loop_outbox, daemon=True)
_outbox_thread.start()


@app.errorhandler(RequestEntityTooLarge)
def tratar_arquivo_muito_grande(_err):
    if request.path.startswith('/api/'):
        return jsonify({'erro': 'Requisição excede o tamanho máximo permitido (5 MB).'}), 413
    return redirect(url_for('admin', err='Arquivo muito grande. O limite máximo é 5 MB.'))


@app.route('/')
def index():
    conn = get_db_connection()
    try:
        produtos = conn.execute(
            'SELECT * FROM produtos WHERE ativo = 1 ORDER BY id ASC'
        ).fetchall()
    finally:
        conn.close()
    return render_template('index.html', produtos=produtos)


@app.route('/admin', methods=['GET', 'POST'])
def admin():
    csrf_token = get_csrf_token()
    erro_login = None

    if request.method == 'POST' and request.form.get('acao') == 'login':
        if not validar_csrf():
            erro_login = 'Sessão expirada. Recarregue a página e tente novamente.'
            return render_template('admin.html', logado=False, erro_login=erro_login, csrf_token=csrf_token), 400

        ip = _ip_cliente()
        if _login_bloqueado(ip):
            erro_login = 'Muitas tentativas incorretas. Aguarde alguns minutos.'
            return render_template('admin.html', logado=False, erro_login=erro_login, csrf_token=csrf_token), 429

        if not ADMIN_PASSWORD:
            erro_login = 'ADMIN_PASSWORD não configurada nas variáveis de ambiente.'
            return render_template('admin.html', logado=False, erro_login=erro_login, csrf_token=csrf_token), 500

        senha = request.form.get('senha', '')
        if hmac.compare_digest(senha, ADMIN_PASSWORD):
            _limpar_falhas_login(ip)
            session['admin_logado'] = True
            return redirect(url_for('admin'))

        _registrar_falha_login(ip)
        erro_login = 'Senha incorreta. Tente novamente.'

    if not session.get('admin_logado'):
        return render_template('admin.html', logado=False, erro_login=erro_login, csrf_token=csrf_token)

    conn = get_db_connection()
    mensagem = request.args.get('msg')
    erro = request.args.get('err')

    try:
        if request.method == 'POST':
            if not validar_csrf():
                return redirect(url_for('admin', err='Token de segurança inválido. Recarregue a página e tente novamente.'))

            acao = request.form.get('acao')

            if acao == 'atualizar_produto':
                try:
                    prod_id = int(request.form.get('id', ''))
                    preco = float((request.form.get('preco') or '').replace(',', '.'))
                    estoque = int(request.form.get('estoque', ''))
                except (ValueError, TypeError):
                    return redirect(url_for('admin', err='Preço, estoque ou ID inválidos.'))

                if preco <= 0 or estoque < 0:
                    return redirect(url_for('admin', err='Preço deve ser maior que zero e estoque não pode ser negativo.'))

                descricao = (request.form.get('descricao') or '').strip()
                try:
                    foto_nova = salvar_foto_muda(request.files.get('imagem_arquivo'))
                except ValueError as exc:
                    return redirect(url_for('admin', err=str(exc)))

                atual = conn.execute('SELECT nome, imagem FROM produtos WHERE id = ? AND ativo = 1', (prod_id,)).fetchone()
                if not atual:
                    return redirect(url_for('admin', err='Produto não encontrado.'))

                nome = (request.form.get('nome') or atual['nome']).strip()
                if not nome:
                    return redirect(url_for('admin', err='O nome da muda não pode ficar vazio.'))

                if foto_nova:
                    conn.execute(
                        'UPDATE produtos SET nome = ?, descricao = ?, preco = ?, estoque = ?, imagem = ? WHERE id = ?',
                        (nome, descricao, round(preco, 2), estoque, foto_nova, prod_id)
                    )
                    conn.commit()
                    remover_upload_se_orfao(conn, atual['imagem'])
                else:
                    conn.execute(
                        'UPDATE produtos SET nome = ?, descricao = ?, preco = ?, estoque = ? WHERE id = ?',
                        (nome, descricao, round(preco, 2), estoque, prod_id)
                    )
                    conn.commit()
                return redirect(url_for('admin', msg='Produto atualizado com sucesso!'))

            elif acao == 'novo_produto':
                nome = (request.form.get('nome') or '').strip()
                descricao = (request.form.get('descricao') or '').strip()
                try:
                    preco = float((request.form.get('preco') or '').replace(',', '.'))
                    estoque = int(request.form.get('estoque') or 0)
                except (ValueError, TypeError):
                    return redirect(url_for('admin', err='Informe um preço e estoque válidos para cadastrar a muda.'))

                if not nome or preco <= 0 or estoque < 0:
                    return redirect(url_for('admin', err='Nome obrigatório, preço maior que zero e estoque >= 0.'))

                try:
                    imagem = salvar_foto_muda(request.files.get('imagem_arquivo'))
                except ValueError as exc:
                    return redirect(url_for('admin', err=str(exc)))

                conn.execute(
                    'INSERT INTO produtos (nome, descricao, preco, estoque, imagem, ativo) VALUES (?, ?, ?, ?, ?, 1)',
                    (nome, descricao, round(preco, 2), estoque, imagem)
                )
                conn.commit()
                return redirect(url_for('admin', msg=f'Muda "{nome}" cadastrada com sucesso!'))

            elif acao == 'excluir_produto':
                try:
                    prod_id = int(request.form.get('id', ''))
                except (ValueError, TypeError):
                    return redirect(url_for('admin', err='ID de produto inválido.'))

                atual = conn.execute('SELECT imagem FROM produtos WHERE id = ?', (prod_id,)).fetchone()
                if not atual:
                    return redirect(url_for('admin', err='Produto não encontrado.'))

                tem_pedidos = conn.execute(
                    'SELECT 1 FROM itens_pedido WHERE produto_id = ? LIMIT 1',
                    (prod_id,)
                ).fetchone()

                if tem_pedidos:
                    conn.execute('UPDATE produtos SET ativo = 0 WHERE id = ?', (prod_id,))
                else:
                    conn.execute('DELETE FROM produtos WHERE id = ?', (prod_id,))
                    remover_upload_se_orfao(conn, atual['imagem'])

                conn.commit()
                return redirect(url_for('admin', msg='Produto removido do catálogo.'))

            elif acao == 'alterar_status_pedido':
                try:
                    pedido_id = int(request.form.get('id', ''))
                except (ValueError, TypeError):
                    return redirect(url_for('admin', err='ID de pedido inválido.'))

                novo_status = (request.form.get('novo_status') or 'Em separação').strip()
                if novo_status not in ('Em separação', 'Enviado'):
                    novo_status = 'Em separação'
                conn.execute('UPDATE pedidos SET status = ? WHERE id = ?', (novo_status, pedido_id))
                conn.commit()
                return redirect(url_for('admin', msg=f'Status do pedido #{pedido_id} alterado para "{novo_status}".'))

        produtos = conn.execute('SELECT * FROM produtos WHERE ativo = 1 ORDER BY id ASC').fetchall()
        pedidos_rows = conn.execute('SELECT * FROM pedidos ORDER BY id DESC LIMIT 50').fetchall()

        itens_por_pedido: dict[int, list[dict]] = defaultdict(list)
        if pedidos_rows:
            ids = [p['id'] for p in pedidos_rows]
            placeholders = ','.join('?' for _ in ids)
            itens_rows = conn.execute(
                f'''SELECT ip.pedido_id, ip.quantidade, ip.preco_unitario,
                           COALESCE(ip.produto_nome, pr.nome, 'Muda') AS nome
                    FROM itens_pedido ip
                    LEFT JOIN produtos pr ON pr.id = ip.produto_id
                    WHERE ip.pedido_id IN ({placeholders})''',
                ids
            ).fetchall()
            for item in itens_rows:
                itens_por_pedido[item['pedido_id']].append(dict(item))

        pedidos = []
        for p in pedidos_rows:
            ped_dict = dict(p)
            if ped_dict.get('status') in ('Recebido', 'Em Separação'):
                ped_dict['status'] = 'Em separação'
            tel_digitos = re.sub(r'\D', '', ped_dict.get('cliente_telefone') or '')
            if tel_digitos and not (tel_digitos.startswith('55') and len(tel_digitos) in (12, 13)):
                tel_digitos = f'55{tel_digitos}'
            ped_dict['whatsapp_link'] = tel_digitos
            pedidos.append({
                **ped_dict,
                'itens': itens_por_pedido.get(p['id'], [])
            })

        return render_template(
            'admin.html',
            logado=True,
            produtos=produtos,
            pedidos=pedidos,
            mensagem=mensagem,
            erro=erro,
            csrf_token=csrf_token
        )
    finally:
        conn.close()


@app.route('/admin/logout')
def admin_logout():
    session.pop('admin_logado', None)
    return redirect(url_for('admin'))


@app.route('/api/pedidos', methods=['POST'])
def criar_pedido():
    dados = request.get_json(silent=True) or {}
    cliente_nome = (dados.get('cliente_nome') or '').strip()
    cliente_email = (dados.get('cliente_email') or '').strip()
    cliente_telefone = (dados.get('cliente_telefone') or '').strip()
    itens = dados.get('itens')

    if not cliente_nome or not cliente_email or not cliente_telefone:
        return jsonify({'erro': 'Nome, e-mail e WhatsApp são obrigatórios.'}), 400

    if not EMAIL_REGEX.match(cliente_email):
        return jsonify({'erro': 'Informe um endereço de e-mail válido.'}), 400

    digitos_tel = re.sub(r'\D', '', cliente_telefone)
    if digitos_tel.startswith('55') and len(digitos_tel) in (12, 13):
        digitos_tel = digitos_tel[2:]
    if not re.match(r'^[1-9]{2}9?\d{8}$', digitos_tel):
        return jsonify({'erro': 'Informe um WhatsApp válido com DDD (ex: 38 99999-8888).'}), 400
    cliente_telefone = digitos_tel

    if not isinstance(itens, list) or not itens:
        return jsonify({'erro': 'O carrinho está vazio.'}), 400

    quantidades_por_id: dict[int, int] = defaultdict(int)
    try:
        for item in itens:
            if not isinstance(item, dict):
                return jsonify({'erro': 'Formato inválido nos itens do carrinho.'}), 400
            produto_id = int(item.get('id', 0))
            quantidade = int(item.get('quantidade', 0))
            if produto_id <= 0 or quantidade <= 0:
                continue
            quantidades_por_id[produto_id] += quantidade
    except (ValueError, TypeError):
        return jsonify({'erro': 'ID ou quantidade inválida no carrinho.'}), 400

    if not quantidades_por_id:
        return jsonify({'erro': 'Nenhum item válido no carrinho.'}), 400

    conn = get_db_connection()
    cursor = conn.cursor()

    try:
        conn.execute('BEGIN IMMEDIATE')
        total = 0.0
        itens_validados = []

        for produto_id, quantidade in quantidades_por_id.items():
            produto = cursor.execute(
                'SELECT id, nome, preco, estoque FROM produtos WHERE id = ? AND ativo = 1',
                (produto_id,)
            ).fetchone()

            if not produto:
                conn.rollback()
                return jsonify({'erro': f'Produto ID {produto_id} não encontrado.'}), 404

            cursor.execute(
                '''UPDATE produtos
                   SET estoque = estoque - ?
                   WHERE id = ? AND estoque >= ? AND ativo = 1''',
                (quantidade, produto_id, quantidade)
            )
            if cursor.rowcount == 0:
                conn.rollback()
                return jsonify({
                    'erro': f"Estoque insuficiente para {produto['nome']} (disponível: {produto['estoque']})."
                }), 400

            subtotal = produto['preco'] * quantidade
            total += subtotal
            itens_validados.append({
                'produto_id': produto['id'],
                'nome': produto['nome'],
                'quantidade': quantidade,
                'preco_unitario': produto['preco']
            })

        tracking_token = secrets.token_urlsafe(16)
        cursor.execute(
            '''INSERT INTO pedidos
               (cliente_nome, cliente_email, cliente_telefone, total, status, tracking_token, evento_publicado)
               VALUES (?, ?, ?, ?, ?, ?, 0)''',
            (cliente_nome, cliente_email, cliente_telefone, round(total, 2), 'Em separação', tracking_token)
        )
        pedido_id = cursor.lastrowid

        for item in itens_validados:
            cursor.execute(
                '''INSERT INTO itens_pedido (pedido_id, produto_id, produto_nome, quantidade, preco_unitario)
                   VALUES (?, ?, ?, ?, ?)''',
                (pedido_id, item['produto_id'], item['nome'], item['quantidade'], item['preco_unitario'])
            )

        conn.commit()

        evento = {
            'pedido_id': pedido_id,
            'cliente_nome': cliente_nome,
            'cliente_email': cliente_email,
            'cliente_telefone': cliente_telefone,
            'total': round(total, 2),
            'status': 'Em separação',
            'itens': itens_validados
        }
        if publicar_evento_pedido(evento):
            conn.execute('UPDATE pedidos SET evento_publicado = 1 WHERE id = ?', (pedido_id,))
            conn.commit()

        return jsonify({
            'pedido_id': pedido_id,
            'tracking_token': tracking_token,
            'status': 'Em separação',
            'total': round(total, 2)
        }), 201

    except Exception:
        conn.rollback()
        logger.exception('Falha ao processar pedido')
        return jsonify({'erro': 'Erro interno ao processar pedido. Tente novamente.'}), 500
    finally:
        conn.close()


@app.route('/api/pedidos/<int:pedido_id>', methods=['GET'])
def consultar_pedido(pedido_id):
    token = request.args.get('token', '')
    conn = get_db_connection()
    try:
        pedido = conn.execute(
            'SELECT id, cliente_nome, total, status, tracking_token, criado_em FROM pedidos WHERE id = ?',
            (pedido_id,)
        ).fetchone()
    finally:
        conn.close()

    if not pedido:
        return jsonify({'erro': 'Pedido não encontrado.'}), 404

    token_esperado = pedido['tracking_token'] or ''
    if not token_esperado or not token or not hmac.compare_digest(token_esperado, token):
        return jsonify({'erro': 'Acesso não autorizado ao pedido.'}), 403

    dados = dict(pedido)
    dados.pop('tracking_token', None)
    return jsonify(dados)


if __name__ == '__main__':
    debug_ativo = os.getenv('FLASK_DEBUG', 'false').lower() == 'true'
    app.run(debug=debug_ativo, host='0.0.0.0', port=5000)
