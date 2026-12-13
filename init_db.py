import sqlite3

def criar_banco():
    # Cria (ou abre) o arquivo do banco de dados na raiz do projeto
    conn = sqlite3.connect('ecommerce.db')
    cursor = conn.cursor()

    # Ativa o modo WAL para evitar bloqueios quando o Flask e os workers acessarem juntos
    cursor.execute('PRAGMA journal_mode=WAL;')

    # 1. Tabela de Mudas (Produtos)
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS produtos (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            nome TEXT NOT NULL,
            descricao TEXT NOT NULL,
            preco REAL NOT NULL,
            estoque INTEGER NOT NULL,
            imagem TEXT NOT NULL
        )
    ''')

    # 2. Tabela de Pedidos
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS pedidos (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cliente_nome TEXT NOT NULL,
            cliente_email TEXT NOT NULL,
            total REAL NOT NULL,
            status TEXT NOT NULL DEFAULT 'Recebido',
            criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    # 3. Tabela de Itens de cada Pedido
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS itens_pedido (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pedido_id INTEGER NOT NULL,
            produto_id INTEGER NOT NULL,
            quantidade INTEGER NOT NULL,
            preco_unitario REAL NOT NULL,
            FOREIGN KEY (pedido_id) REFERENCES pedidos(id),
            FOREIGN KEY (produto_id) REFERENCES produtos(id)
        )
    ''')

    # Verifica se já existem produtos cadastrados para não duplicar se rodar o script duas vezes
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
                '/static/img/strawberry.jpg'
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
    print("Banco 'ecommerce.db' configurado e pronto para uso!")

if __name__ == '__main__':
    criar_banco()