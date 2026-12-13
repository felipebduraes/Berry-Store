import re
import json
import os
import sqlite3
import uuid
from werkzeug.utils import secure_filename
from flask import Flask, render_template, request, jsonify, session, redirect, url_for

RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
RABBITMQ_USER = os.getenv('RABBITMQ_USER', 'berrygarden')
RABBITMQ_PASS = os.getenv('RABBITMQ_PASS', 'juliana30')
ADMIN_PASSWORD = os.getenv('ADMIN_PASSWORD', 'juliana30')

try:
    import pika
except ImportError:
    pika = None

app = Flask(__name__)
app.secret_key = os.getenv('SECRET_KEY', 'berry-garden-secret-2026')
DB_PATH = os.getenv('DB_PATH', 'ecommerce.db')

UPLOAD_FOLDER = os.path.join('static', 'uploads')
ALLOWED_EXTENSIONS = {'png', 'jpg', 'jpeg', 'webp', 'gif'}
os.makedirs(UPLOAD_FOLDER, exist_ok=True)
app.config['UPLOAD_FOLDER'] = UPLOAD_FOLDER


def arquivo_permitido(filename: str) -> bool:
    return '.' in filename and filename.rsplit('.', 1)[1].lower() in ALLOWED_EXTENSIONS


def salvar_foto_muda(file_storage) -> str:
    if not file_storage or not file_storage.filename:
        return ''
    if not arquivo_permitido(file_storage.filename):
        return ''
    ext = file_storage.filename.rsplit('.', 1)[1].lower()
    nome_seguro = f"{uuid.uuid4().hex[:12]}_{secure_filename(file_storage.filename.rsplit('.', 1)[0])}.{ext}"
    caminho_fisico = os.path.join(app.config['UPLOAD_FOLDER'], nome_seguro)
    file_storage.save(caminho_fisico)
    return f"/static/uploads/{nome_seguro}"


def get_db_connection():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA journal_mode=WAL;')
    return conn


def publicar_evento_pedido(payload: dict) -> bool:
    """Publica o evento do pedido no exchange fanout do RabbitMQ."""
    if pika is None:
        return False
    try:
        credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(
                host=RABBITMQ_HOST,
                credentials=credentials,
                connection_attempts=1,
                retry_delay=0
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
        connection.close()
        return True
    except Exception as exc:
        print(f"[AVISO RabbitMQ] Broker offline no momento ({exc}). Pedido gravado no SQLite.")
        return False


@app.route('/')
def index():
    conn = get_db_connection()
    produtos = conn.execute('SELECT * FROM produtos ORDER BY id ASC').fetchall()
    conn.close()
    return render_template('index.html', produtos=produtos)


@app.route('/admin', methods=['GET', 'POST'])
def admin():
    erro_login = None
    if request.method == 'POST' and request.form.get('acao') == 'login':
        senha = request.form.get('senha', '')
        if senha == ADMIN_PASSWORD:
            session['admin_logado'] = True
            return redirect(url_for('admin'))
        erro_login = 'Senha incorreta. Tente novamente.'

    if not session.get('admin_logado'):
        return render_template('admin.html', logado=False, erro_login=erro_login)

    conn = get_db_connection()
    mensagem = request.args.get('msg')

    if request.method == 'POST':
        acao = request.form.get('acao')

        if acao == 'atualizar_produto':
            prod_id = int(request.form.get('id'))
            descricao = (request.form.get('descricao') or '').strip()
            preco = float(request.form.get('preco', 0).replace(',', '.'))
            estoque = int(request.form.get('estoque', 0))
            foto_nova = salvar_foto_muda(request.files.get('imagem_arquivo'))

            if foto_nova:
                conn.execute(
                    'UPDATE produtos SET descricao = ?, preco = ?, estoque = ?, imagem = ? WHERE id = ?',
                    (descricao, round(preco, 2), max(0, estoque), foto_nova, prod_id)
                )
            else:
                conn.execute(
                    'UPDATE produtos SET descricao = ?, preco = ?, estoque = ? WHERE id = ?',
                    (descricao, round(preco, 2), max(0, estoque), prod_id)
                )
            conn.commit()
            conn.close()
            return redirect(url_for('admin', msg='Produto atualizado com sucesso!'))

        elif acao == 'novo_produto':
            nome = (request.form.get('nome') or '').strip()
            descricao = (request.form.get('descricao') or '').strip()
            preco = float((request.form.get('preco') or '0').replace(',', '.'))
            estoque = int(request.form.get('estoque') or 0)
            imagem = (request.form.get('imagem') or '').strip()

            foto_enviada = salvar_foto_muda(request.files.get('imagem_arquivo'))
            if foto_enviada:
                imagem = foto_enviada

            if nome and preco > 0:
                colunas_info = conn.execute('PRAGMA table_info(produtos)').fetchall()
                colunas = [c['name'] for c in colunas_info]
                if 'imagem' in colunas and 'descricao' in colunas:
                    conn.execute(
                        'INSERT INTO produtos (nome, descricao, preco, estoque, imagem) VALUES (?, ?, ?, ?, ?)',
                        (nome, descricao, round(preco, 2), max(0, estoque), imagem)
                    )
                elif 'descricao' in colunas:
                    conn.execute(
                        'INSERT INTO produtos (nome, descricao, preco, estoque) VALUES (?, ?, ?, ?)',
                        (nome, descricao, round(preco, 2), max(0, estoque))
                    )
                else:
                    conn.execute(
                        'INSERT INTO produtos (nome, preco, estoque) VALUES (?, ?, ?)',
                        (nome, round(preco, 2), max(0, estoque))
                    )
                conn.commit()
                conn.close()
                return redirect(url_for('admin', msg=f'Muda "{nome}" cadastrada com sucesso!'))

        elif acao == 'excluir_produto':
            prod_id = int(request.form.get('id'))
            conn.execute('DELETE FROM produtos WHERE id = ?', (prod_id,))
            conn.commit()
            conn.close()
            return redirect(url_for('admin', msg='Produto removido do catálogo.'))

        elif acao == 'alterar_status_pedido':
            pedido_id = int(request.form.get('id'))
            novo_status = (request.form.get('novo_status') or 'Em separação').strip()
            if novo_status not in ('Em separação', 'Enviado'):
                novo_status = 'Em separação'
            conn.execute('UPDATE pedidos SET status = ? WHERE id = ?', (novo_status, pedido_id))
            conn.commit()
            conn.close()
            return redirect(url_for('admin', msg=f'Status do pedido #{pedido_id} alterado para "{novo_status}".'))

    produtos = conn.execute('SELECT * FROM produtos ORDER BY id ASC').fetchall()
    pedidos_rows = conn.execute('SELECT * FROM pedidos ORDER BY id DESC LIMIT 50').fetchall()

    pedidos = []
    for p in pedidos_rows:
        itens = conn.execute(
            '''SELECT ip.quantidade, ip.preco_unitario, pr.nome
               FROM itens_pedido ip
               LEFT JOIN produtos pr ON pr.id = ip.produto_id
               WHERE ip.pedido_id = ?''',
            (p['id'],)
        ).fetchall()
        ped_dict = dict(p)
        if ped_dict.get('status') == 'Recebido':
            ped_dict['status'] = 'Em separação'
        pedidos.append({
            **ped_dict,
            'itens': [dict(i) for i in itens]
        })

    conn.close()
    return render_template('admin.html', logado=True, produtos=produtos, pedidos=pedidos, mensagem=mensagem)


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
    itens = dados.get('itens') or []

    if not cliente_nome or not cliente_email or not cliente_telefone:
        return jsonify({'erro': 'Nome, e-mail e WhatsApp são obrigatórios.'}), 400

    digitos_tel = re.sub(r'\D', '', cliente_telefone)
    if digitos_tel.startswith('55') and len(digitos_tel) in (12, 13):
        digitos_tel = digitos_tel[2:]
    if not re.match(r'^[1-9]{2}9?\d{8}$', digitos_tel):
        return jsonify({'erro': 'Informe um WhatsApp válido com DDD (ex: 38 99999-8888).'}), 400
    cliente_telefone = digitos_tel
    if not itens:
        return jsonify({'erro': 'O carrinho está vazio.'}), 400

    conn = get_db_connection()
    cursor = conn.cursor()

    try:
        total = 0.0
        itens_validados = []

        for item in itens:
            produto_id = int(item.get('id', 0))
            quantidade = int(item.get('quantidade', 0))
            if quantidade <= 0:
                continue

            produto = cursor.execute(
                'SELECT id, nome, preco, estoque FROM produtos WHERE id = ?',
                (produto_id,)
            ).fetchone()

            if not produto:
                conn.rollback()
                return jsonify({'erro': f'Produto ID {produto_id} não encontrado.'}), 404

            if produto['estoque'] < quantidade:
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

        if not itens_validados:
            conn.rollback()
            return jsonify({'erro': 'Nenhum item válido no carrinho.'}), 400

        cursor.execute(
            '''INSERT INTO pedidos (cliente_nome, cliente_email, cliente_telefone, total, status)
               VALUES (?, ?, ?, ?, ?)''',
            (cliente_nome, cliente_email, cliente_telefone, round(total, 2), 'Em separação')
        )
        pedido_id = cursor.lastrowid

        for item in itens_validados:
            cursor.execute(
                '''INSERT INTO itens_pedido (pedido_id, produto_id, quantidade, preco_unitario)
                   VALUES (?, ?, ?, ?)''',
                (pedido_id, item['produto_id'], item['quantidade'], item['preco_unitario'])
            )
            cursor.execute(
                'UPDATE produtos SET estoque = estoque - ? WHERE id = ?',
                (item['quantidade'], item['produto_id'])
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
        publicar_evento_pedido(evento)

        return jsonify({
            'pedido_id': pedido_id,
            'status': 'Em separação',
            'total': round(total, 2)
        }), 201

    except Exception as exc:
        conn.rollback()
        return jsonify({'erro': f'Erro interno ao processar pedido: {exc}'}), 500
    finally:
        conn.close()


@app.route('/api/pedidos/<int:pedido_id>', methods=['GET'])
def consultar_pedido(pedido_id):
    conn = get_db_connection()
    pedido = conn.execute(
        'SELECT id, cliente_nome, total, status, criado_em FROM pedidos WHERE id = ?',
        (pedido_id,)
    ).fetchone()
    conn.close()

    if not pedido:
        return jsonify({'erro': 'Pedido não encontrado.'}), 404

    return jsonify(dict(pedido))


if __name__ == '__main__':
    app.run(debug=True, host='0.0.0.0', port=5000)
