# Berry Garden — Plataforma Distribuída de E-commerce e Processamento Assíncrono de Pedidos

> **Projeto desenvolvido para a disciplina de Sistemas Distribuídos, ministrada pelo Prof. Me. Adriano Antunes Prates.**

---

## Visão Geral

O **Berry Garden** é uma aplicação web de e-commerce especializada na comercialização de mudas de frutas vermelhas (*Blueberry*, *Raspberry*, *Blackberry* e *Strawberry*), projetada sob uma **arquitetura distribuída e orientada a eventos**.

O objetivo principal do projeto é demonstrar na prática os conceitos fundamentais de **Sistemas Distribuídos** — como comunicação assíncrona via mensageria, desacoplamento entre produtor e consumidores, processamento concorrente por *workers* independentes, persistência distribuída, tolerância a falhas e exposição segura de serviços em rede.

Quando um cliente finaliza uma compra na vitrine:
1. A aplicação web valida os dados, registra o pedido no banco de dados e publica imediatamente um **evento de pedido criado** no **RabbitMQ**, retornando resposta rápida ao cliente sem bloquear a requisição HTTP.
2. **Workers distribuídos** consomem os eventos de forma assíncrona e independente:
   - **`worker-estoque`:** processa a confirmação de separação e atualização do status do pedido.
   - **`worker-notificacao`:** integra-se à **Evolution API** para disparar automaticamente uma mensagem de confirmação e acompanhamento do pedido diretamente no **WhatsApp** do cliente.
3. A interface do cliente realiza acompanhamento dinâmico do status do pedido em tempo real, enquanto o painel administrativo (`/admin`) permite gerenciar catálogo, preços, descrições, imagens, estoque e status das ordens de separação.

---

## Arquitetura do Sistema

O sistema é composto por 8 serviços orquestrados via **Docker Compose**, isolados em rede interna:

- **Web & API REST (`berry-web` — Python / Flask):** serve a vitrine responsiva, o painel administrativo (`/admin`) e os endpoints de checkout e consulta de status, atuando como *Producer* de eventos no RabbitMQ.
- **Message Broker (`berry-rabbitmq` — RabbitMQ 3 Management):** gerencia filas, roteamento e entrega confiável de mensagens entre a aplicação web e os *workers* consumidores.
- **Worker de Estoque e Status (`berry-worker-estoque`):** consumidor assíncrono responsável pelo processamento da ordem de separação e transição de estados do pedido.
- **Worker de Notificação (`berry-worker-notificacao`):** consumidor assíncrono que realiza chamadas HTTP REST para envio de notificações transacionais via WhatsApp.
- **Gateway WhatsApp (`berry-evolution` — Evolution API):** microsserviço responsável pela conexão com o WhatsApp e envio automatizado de mensagens aos clientes.
- **Banco Relacional da API (`berry-evolution-db` — PostgreSQL 15):** persistência de sessões e instâncias da Evolution API.
- **Cache em Memória (`berry-evolution-redis` — Redis 7):** gerenciamento de cache e filas internas de baixa latência da Evolution API.
- **Banco da Loja (`SQLite`):** persistência leve e transacional de produtos, estoque, pedidos e itens do e-commerce.
- **Ingress / Túnel Seguro (`berry_cloudflared` — Cloudflare Tunnel):** exposição segura da aplicação web em produção (`https://www.berrygarden.com.br`) com TLS/HTTPS.
