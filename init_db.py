import os
import sqlite3

DB_PATH = os.getenv('DB_PATH', 'ecommerce.db')


def garantir_schema(conn: sqlite3.Connection) -> None:
    """Cria as tabelas e aplica migrações leves idempotentes no SQLite."""
    cursor = conn.cursor()
    cursor.execute('PRAGMA journal_mode=WAL;')
    cursor.execute('PRAGMA foreign_keys = ON;')

    # 1. Tabela de Mudas (Produtos)
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS produtos (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            nome TEXT NOT NULL,
            descricao TEXT NOT NULL,
            preco REAL NOT NULL,
            estoque INTEGER NOT NULL,
            imagem TEXT NOT NULL,
            ativo INTEGER NOT NULL DEFAULT 1
        )
    ''')

    # 2. Tabela de Pedidos
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS pedidos (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cliente_nome TEXT NOT NULL,
            cliente_email TEXT NOT NULL,
            cliente_telefone TEXT NOT NULL DEFAULT '',
            total REAL NOT NULL,
            status TEXT NOT NULL DEFAULT 'Em separação',
            tracking_token TEXT,
            evento_publicado INTEGER NOT NULL DEFAULT 1,
            criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    # 3. Tabela de Itens de cada Pedido
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS itens_pedido (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pedido_id INTEGER NOT NULL,
            produto_id INTEGER NOT NULL,
            produto_nome TEXT,
            quantidade INTEGER NOT NULL,
            preco_unitario REAL NOT NULL,
            FOREIGN KEY (pedido_id) REFERENCES pedidos(id),
            FOREIGN KEY (produto_id) REFERENCES produtos(id)
        )
    ''')

    # Migrações para bancos antigos já existentes
    colunas_produtos = {r[1] for r in cursor.execute('PRAGMA table_info(produtos)').fetchall()}
    if 'ativo' not in colunas_produtos:
        cursor.execute('ALTER TABLE produtos ADD COLUMN ativo INTEGER NOT NULL DEFAULT 1')

    colunas_pedidos = {r[1] for r in cursor.execute('PRAGMA table_info(pedidos)').fetchall()}
    if 'cliente_telefone' not in colunas_pedidos:
        cursor.execute("ALTER TABLE pedidos ADD COLUMN cliente_telefone TEXT NOT NULL DEFAULT ''")
    if 'tracking_token' not in colunas_pedidos:
        cursor.execute('ALTER TABLE pedidos ADD COLUMN tracking_token TEXT')
    if 'evento_publicado' not in colunas_pedidos:
        cursor.execute('ALTER TABLE pedidos ADD COLUMN evento_publicado INTEGER NOT NULL DEFAULT 1')

    colunas_itens = {r[1] for r in cursor.execute('PRAGMA table_info(itens_pedido)').fetchall()}
    if 'produto_nome' not in colunas_itens:
        cursor.execute('ALTER TABLE itens_pedido ADD COLUMN produto_nome TEXT')

    conn.commit()


def criar_banco():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    garantir_schema(conn)
    cursor = conn.cursor()

    cursor.execute('SELECT COUNT(*) FROM produtos')
    if cursor.fetchone()[0] == 0:
        mudas = [
            (
                'Muda de Blueberry (Mirtilo)',
                'Cultivar Biloxi de alta produtividade, ideal para vasos ou solo ácido. Frutos doces e firmes.',
                29.90,
                15,
                '/static/img/blueberry.jpg'
            ),
            (
                'Muda de Raspberry (Framboesa)',
                'Framboesa vermelha vigorosa, colheita rápida e excelente adaptação em clima ameno.',
                34.50,
                12,
                '/static/img/raspberry.jpg'
            ),
            (
                'Muda de Blackberry (Amora-preta)',
                'Variedade sem espinhos, fácil manejo e frutos grandes ricos em antioxidantes.',
                24.90,
                20,
                '/static/img/blackberry.jpg'
            ),
            (
                'Muda de Strawberry (Morango)',
                'Morangueiro Albion de dia neutro, produz frutos doces o ano inteiro em jardineiras ou canteiros.',
                14.90,
                30,
                '/static/img/strawberry.jpeg'
            )
        ]

        cursor.executemany('''
            INSERT INTO produtos (nome, descricao, preco, estoque, imagem)
            VALUES (?, ?, ?, ?, ?)
        ''', mudas)
        print("4 mudas de berries cadastradas com sucesso!")
    else:
        print("Os produtos já estavam cadastrados no banco.")

    conn.commit()
    conn.close()
    print(f"Banco '{DB_PATH}' configurado e pronto para uso!")


if __name__ == '__main__':
    criar_banco()
