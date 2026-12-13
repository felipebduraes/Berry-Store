# 🌱 Berry Garden — Plataforma Distribuída de E-commerce e Processamento Assíncrono de Pedidos

> **Projeto desenvolvido para a disciplina de Sistemas Distribuídos, ministrada pelo Prof. Me. Adriano Antunes Prates.**

---

## 📋 Visão Geral

O **Berry Garden** é uma plataforma web de e-commerce especializada na comercialização de mudas selecionadas de frutas vermelhas (*Blueberry*, *Raspberry*, *Blackberry* e *Strawberry*), projetada sob uma **arquitetura distribuída e orientada a eventos**.

A plataforma foi desenvolvida para unir uma experiência de compra rápida e responsiva para o cliente final à aplicação prática dos conceitos fundamentais de **Sistemas Distribuídos** — incluindo comunicação assíncrona via mensageria, desacoplamento entre serviços, processamento concorrente por *workers* independentes, alta disponibilidade e exposição segura em nuvem.

### Como funciona o fluxo de um pedido

1. **Compra na Vitrine:** o cliente navega pelo catálogo, escolhe as mudas desejadas, preenche os dados de entrega e finaliza o pedido diretamente pelo site (`https://www.berrygarden.com.br`).
2. **Publicação Assíncrona de Eventos:** a aplicação registra o pedido e publica imediatamente um evento em um *broker* de mensageria (**RabbitMQ**), confirmando a solicitação ao cliente de forma instantânea, sem travar a navegação.
3. **Processamento Distribuído por Workers:**
   - **Gestão de Estoque e Separação:** um *worker* dedicado processa a reserva dos itens e atualiza o status do pedido em tempo real.
   - **Notificação Automatizada via WhatsApp:** outro *worker* independente comunica-se com a **Evolution API** e envia automaticamente os detalhes e atualizações do pedido diretamente no WhatsApp do cliente.

---

## 🏗️ Arquitetura do Sistema

A solução opera em ambiente containerizado e distribuído, com serviços isolados que se comunicam por protocolos padrão de mercado:

- **Aplicação Web (Python / Flask):** interface responsiva da loja online, vitrine de produtos, carrinho dinâmico e acompanhamento de pedidos em tempo real.
- **Broker de Mensageria (RabbitMQ):** responsável pelo roteamento e entrega confiável de mensagens assíncronas entre a loja e os serviços de processamento.
- **Workers Assíncronos (Python / Pika):** consumidores independentes que processam estoque, atualização de estados e disparos de notificações em paralelo.
- **Gateway de Mensageria WhatsApp (Evolution API):** microsserviço integrado para comunicação transacional automatizada com os clientes.
- **Persistência e Cache Distribuído (PostgreSQL, Redis e SQLite):** armazenamento estruturado dos dados da loja, sessões de mensageria e cache em memória de baixa latência.
- **Infraestrutura e Segurança de Rede (Docker & Cloudflare Tunnel):** orquestração automatizada dos serviços com reinício contínuo e publicação segura via HTTPS/TLS.

---

## 🛠️ Tecnologias e Ferramentas Utilizadas

- **Linguagens:** Python, HTML5, CSS3, JavaScript (ES6+), SQL e YAML
- **Frameworks e Bibliotecas:** Flask, Pika (cliente AMQP), Requests e Jinja2
- **Mensageria e Comunicação:** RabbitMQ (AMQP 0-9-1) e Evolution API (WhatsApp)
- **Bancos de Dados e Cache:** PostgreSQL, Redis e SQLite
- **Infraestrutura e Cloud:** Docker, Docker Compose, Cloudflare Tunnel (HTTPS) e Git/GitHub

---

## 🎯 Conceitos de Sistemas Distribuídos Aplicados

- **Comunicação Assíncrona:** separação entre o recebimento do pedido na web e o processamento em segundo plano via filas de mensagens.
- **Arquitetura Orientada a Eventos (EDA):** disparo de eventos de pedido consumidos de forma desacoplada por múltiplos serviços.
- **Concorrência e Paralelismo:** execução simultânea de *workers* independentes para estoque e notificações sem impacto na experiência do usuário.
- **Tolerância a Falhas e Disponibilidade:** isolamento entre containers e recuperação automática dos serviços em produção.

---

## 👨‍💻 Autor

- **Felipe B. Durães** — Idealização, Desenvolvimento Full Stack, Arquitetura Distribuída e Infraestrutura  
  - GitHub: [@felipebduraes](https://github.com/felipebduraes)
