import os


def carregar_env(caminho_env: str | None = None) -> None:
    """Carrega variáveis de um arquivo .env sem sobrescrever variáveis já preenchidas no ambiente."""
    if caminho_env is None:
        caminho_env = os.path.join(os.path.dirname(os.path.abspath(__file__)), '.env')

    if not os.path.isfile(caminho_env):
        return

    with open(caminho_env, 'r', encoding='utf-8') as arquivo:
        for linha in arquivo:
            linha = linha.strip()
            if not linha or linha.startswith('#') or '=' not in linha:
                continue
            chave, valor = linha.split('=', 1)
            chave = chave.strip()
            valor = valor.strip()
            if len(valor) >= 2 and valor[0] == valor[-1] and valor[0] in ('"', "'"):
                valor = valor[1:-1]
            if chave and not os.environ.get(chave):
                os.environ[chave] = valor
