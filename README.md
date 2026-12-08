# MeliCore Checkout Engine

Um protótipo de checkout orientado a eventos, construído com Spring Boot, Temporal.io, PostgreSQL e Apache Kafka. O projeto demonstra a orquestração de um fluxo SAGA e a publicação de eventos por meio de uma outbox.

---

## 📌 Sumário
- [Descrição](#-descrição)
- [Demonstração em Ação](#-demonstração-em-ação)
- [Tecnologias Utilizadas](#-tecnologias-utilizadas)
- [Arquitetura](#-arquitetura)
- [Uso de IA](#-uso-de-ia)
- [Observabilidade e Dashboard de Saúde](#-observabilidade-e-dashboard-de-saúde)
- [CI/CD (GitHub Actions)](#-cicd-github-actions)
- [Preparação para Alta Volumetria (Cenário Black Friday)](#-preparação-para-alta-volumetria-cenário-black-friday)
- [Estrutura de Pastas](#-estrutura-de-pastas)
- [Guia de Execução Passo a Passo](#-guia-de-execução-passo-a-passo)
- [Execução dos Testes Integrados, Unitários e de Carga](#-execução-dos-testes-integrados-unitários-e-de-carga)
- [Visualização de Ordens Processadas (Portal Temporal)](#-visualização-de-ordens-processadas-portal-temporal)
- [Trade-offs de Arquitetura](#-trade-offs-de-arquitetura)
- [Resolução de Problemas (Troubleshooting)](#-resolução-de-problemas-troubleshooting)

---

## 📖 Descrição

O **MeliCore Checkout Engine** inicia um workflow assíncrono para cada solicitação de checkout. O Temporal coordena atividades de estoque, pagamento e envio; a atividade de pagamento aprovado grava um evento na outbox do PostgreSQL, que um poller publica no Kafka ou encaminha para a DLQ.

Estoque, gateway de pagamento, estorno e geração de etiqueta são simulações. A implementação atual não grava uma alteração de pedido junto ao evento, nem inclui consumidores Kafka. Ela ilustra a outbox, mas não demonstra a atomicidade entre uma alteração real de pedido e seu evento.

---

## 🎥 Demonstração em Ação

Abaixo estão demonstrações montadas a partir de uma solicitação real ao ambiente local e capturas das interfaces. Os GIFs são sequências ilustrativas, não gravações contínuas de tela.

### 1. Teste Funcional Isolado (Fluxo de Ordem Única)
Uma solicitação à API retorna `202 Accepted` e um identificador de workflow. A captura do Temporal mostra o estado dessa execução.

<p align="center">
  <img src="./docs/demo-checkout-atualizado.gif" alt="MeliCore Checkout Engine Demo - Ordem Única" width="100%">
</p>

### 2. Observabilidade
Capturas do dashboard de saúde antes e depois de um checkout. Os contadores também podem refletir outras execuções anteriores no ambiente; o Grafana apresenta as métricas históricas.

<p align="center">
  <img src="./docs/demo-observabilidade.gif" alt="Demonstração do dashboard de saúde e métricas" width="100%">
</p>

### 3. Fluxo da informação
Animação esquemática dos componentes e das etapas, incluindo a publicação na outbox e a coleta de métricas.

<p align="center">
  <img src="./docs/fluxo-arquitetura.gif" alt="Fluxo de informações entre API, Temporal, PostgreSQL, Kafka e observabilidade" width="100%">
</p>

---

## 🛠 Tecnologias Utilizadas

* **Linguagem / Framework**: Java 21, Spring Boot 3.x, Spring Data JPA, Spring Kafka
* **Orquestração de Workflows**: Temporal.io (Java SDK)
* **Banco de Dados & Migração**: PostgreSQL 15, Flyway, H2 Database (em memória para testes)
* **Mensageria & Streaming**: Apache Kafka, Embedded Kafka (para testes), Zookeeper
* **Containerização**: Docker, Docker Compose
* **Observabilidade & Resiliência**: Actuator, Micrometer, Prometheus, Grafana, Resilience4j e SDK OpenTelemetry (OTLP)
* **Testes & Carga**: JUnit 5, Embedded Kafka, Spring Boot Test, k6 (Grafana)

---

## 🏗 Arquitetura

```mermaid
flowchart LR
    C[Cliente / k6] -->|POST checkout| API[API Spring Boot]
    API -->|inicia workflow| T[Temporal Server]
    API -->|202 + workflow ID| C
    T <--> W[Worker e atividades SAGA]
    W -->|pagamento aprovado: evento| DB[(PostgreSQL: outbox_events)]
    DB -->|polling a cada 5 s| P[Outbox Poller]
    P -->|publicação| K[Kafka: orders.events]
    P -->|falha de publicação| DLQ[Kafka: orders.dlq]
    API -->|health e métricas| D[Dashboard de saúde]
    API -->|Actuator / Prometheus| M[Prometheus]
    M --> G[Grafana]
```

1. A API inicia `OrderWorkflow` na fila `CHECKOUT_TASK_QUEUE` e devolve o identificador, não o resultado final.
2. O worker executa reserva de estoque, pagamento e geração de etiqueta. Uma recusa do pagamento aciona a liberação de estoque; exceções posteriores podem acionar estorno e liberação. As compensações são simuladas.
3. Um pagamento aprovado grava `PAYMENT_APPROVED` em `outbox_events`. O poller publica no tópico principal e marca o evento como processado; se falhar, tenta a DLQ. Se ambas as publicações falharem, o evento permanece pendente.
4. O dashboard consulta a API agregada de saúde e métricas. O Prometheus coleta `/actuator/prometheus`, e o Grafana consulta o Prometheus.

**Limitações:** o poller pode republicar eventos após falhas entre a publicação e a confirmação no banco; consumidores devem ser idempotentes. Uma publicação bem-sucedida na DLQ é marcada como processada. Não há consumidor ou reprocessamento da DLQ neste projeto. O SDK OpenTelemetry e o exportador OTLP estão configurados, mas o Compose não inclui coletor e o código não demonstra propagação de traces ponta a ponta.

## 🤖 Uso de IA

O GitHub Copilot foi utilizado como assistente no desenvolvimento e na documentação destas melhorias. A aplicação não integra modelo de IA em tempo de execução; decisões e validações permanecem sob responsabilidade dos mantenedores.

---

## ⚡ Preparação para Alta Volumetria (Cenário Black Friday)

O processamento assíncrono, o circuit breaker e as retentativas do Temporal são pontos de partida para experimentos de carga. A capacidade de produção e uma meta de TPS não foram comprovadas; use o teste k6, acompanhe filas e latências e dimensione a infraestrutura antes de assumir qualquer limite.

---

## 📁 Estrutura de Pastas

```text
meli-core-engine/
├── .github/
│   └── workflows/
│       ├── ci.yml
│       └── release.yml
├── docs/
│   ├── demo-checkout-atualizado.gif
│   ├── demo-observabilidade.gif
│   └── fluxo-arquitetura.gif
├── observability/
│   ├── grafana/
│   └── prometheus.yml
├── tests/
│   └── k6/
│       └── k6-spike-test.js          # <-- Teste de carga organizado aqui
├── .dockerignore
├── .gitignore
├── docker-compose.yml
├── Dockerfile
├── pom.xml
├── README.md
└── src/
    ├── main/
    │   ├── java/com/melicore/engine/...
    │   └── resources/
    └── test/
        ├── java/com/melicore/engine/...
        └── resources/
```

---

## 🚀 Guia de Execução Passo a Passo

### Pré-requisitos
* Docker Engine 20.10+ e Docker Compose v2+ instalados.
* `curl` ou qualquer cliente API (Postman, Insomnia).

### 1. Subir a Infraestrutura
Compile e inicie todos os serviços containerizados (PostgreSQL, Kafka, Zookeeper, Temporal e Spring Boot):

```bash
# Preserva os dados existentes e sobe o ecossistema completo
docker compose up --build -d
```

### 2. Verificar a Saúde dos Conteiners
Certifique-se de que todos os conteiners estão com estado **Up**:

```bash
docker-compose ps
```

conteiners esperados:
* `melicore-checkout-engine` (Porta `8080`)
* `melicore-postgres` (Porta `5432`)
* `melicore-kafka` (Porta `29092`)
* `melicore-zookeeper` (Porta `2181`)
* `melicore-temporal` (Porta `7233`)
* `melicore-temporal-ui` (Porta `8233`)
* `melicore-prometheus` (Porta `9090`)
* `melicore-grafana` (Porta `3000`)

### 3. Confirmar Criação Automática dos Tópicos no Kafka
Valide se os tópicos `orders.events` e `orders.dlq` foram criados no broker:

```bash
docker exec -it melicore-kafka kafka-topics --bootstrap-server localhost:29092 --list
```

### 4. Executar o Teste do Checkout Ponta a Ponta (E2E)
Dispare uma transação isolada de checkout via `curl` utilizando o payload JSON de acordo com o seu terminal:

#### 🐧 Linux / macOS / Git Bash:
```bash
curl -X POST http://localhost:8080/api/v1/checkout \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "JEAN-BARBOSA",
    "productId": "PROD-MELI-01",
    "quantity": 2,
    "amount": 150.00
  }'
```

#### 🪟 Windows (Prompt de Comando / CMD):
```cmd
curl -X POST http://localhost:8080/api/v1/checkout -H "Content-Type: application/json" -d "{\"customerId\": \"JEAN-BARBOSA\", \"productId\": \"PROD-MELI-01\", \"quantity\": 2, \"amount\": 150.00}"
```

#### ⚡ Windows (PowerShell):
```powershell
curl -X POST http://localhost:8080/api/v1/checkout `
  -H "Content-Type: application/json" `
  -d '{"customerId": "JEAN-BARBOSA", "productId": "PROD-MELI-01", "quantity": 2, "amount": 150.00}'
```

---

## 🧪 Execução dos Testes Integrados, Unitários e de Carga

### 1. Testes Automatizados (Unidade e Integração)

O projeto conta com uma suíte de testes automatizada que valida o carregamento do contexto da aplicação, persistência de dados e a publicação de mensagens via **Transactional Outbox**.

#### Isolamento do Ambiente de Testes
* **Perfil `@ActiveProfiles("test")`**: Utiliza as configurações isoladas em `src/test/resources/application-test.properties`.
* **Banco de Dados em Memória (H2)**: Substitui o PostgreSQL real durante os testes.
* **Kafka Embarcado (`@EmbeddedKafka`)**: Inicia um broker de Kafka em memória para validar o envio/consumo dos tópicos.
* **Temporal Silenciado**: O registo de workers do Temporal é condicionado via `@ConditionalOnProperty(name = "temporal.worker.enabled", havingValue = "true")`.

#### Como Executar via Terminal:
```bash
mvn verify
```

`verify` executa os testes e o **JaCoCo** (relatório em `target/site/jacoco/index.html`). O build **falha se a cobertura de linhas for inferior a 95%**.

---

## 📊 Observabilidade e Dashboard de Saúde

| Recurso | URL |
|---|---|
| Dashboard de saúde dos serviços (HTML, atualiza a cada 5s) | `http://localhost:8080/dashboard.html` |
| API agregada (saúde + métricas de negócio + JVM) | `http://localhost:8080/api/v1/observability/summary` |
| Health (DB, Kafka, Temporal, Outbox) / liveness / readiness | `/actuator/health`, `/actuator/health/liveness`, `/actuator/health/readiness` |
| Métricas Prometheus | `/actuator/prometheus` |
| Prometheus | `http://localhost:9090` |
| Grafana (dashboard `MeliCore Checkout Engine` provisionado) | `http://localhost:3000` |

Métricas de negócio: `melicore_checkout_requests_total`, `melicore_payments_total{result}`, `melicore_outbox_events_total{result}` e `melicore_outbox_pending` (backlog da outbox; o health `outbox` fica `DOWN` acima de `melicore.outbox.max-pending`, padrão 1000).

O dashboard e os endpoints de observabilidade não têm autenticação nesta configuração. Restrinja seu acesso antes de expô-los em produção.

---

## 🔄 CI/CD (GitHub Actions)

* **`.github/workflows/ci.yml`**: em push/PR para `main` executa `mvn verify` (testes + gate de 95% de cobertura), publica os relatórios como artefatos e valida o build da imagem Docker.
* **`.github/workflows/release.yml`**: ao publicar uma tag `vX.Y.Z` (`git tag v1.0.0 && git push origin v1.0.0`) roda o gate de qualidade, publica a imagem em `ghcr.io/<owner>/<repo>` e cria a GitHub Release com o JAR e notas automáticas.

---

### 2. Teste de Carga em Lote (k6 Spike Test via Docker)

Para simular o cenário de alta concorrência da Black Friday e validar a resiliência do processamento assíncrono das SAGAs no Temporal:

```bash
docker run --rm -i \
  --add-host=host.docker.internal:host-gateway \
  grafana/k6 run - < tests/k6/k6-spike-test.js
```

> **Nota de Performance**: O script de estresse injeta múltiplos VUs (até 50 usuários virtuais simultâneos). Por o endpoint ser assíncrono (`202 Accepted`), a API responde de imediato enquanto o Temporal gerencia a fila `CHECKOUT_TASK_QUEUE` em segundo plano sem travar o servidor.

---

## 🖥 Visualização de Ordens Processadas (Portal Temporal)

Todas as ordens e workflows SAGA processados podem ser inspecionados em tempo real através do portal Web do **Temporal.io**:

1. Acesse no seu navegador: **`http://localhost:8233`**
2. No menu principal, clique em **Workflows**.
3. Na lista, você encontrará o fluxo `OrderWorkflow` registrado com o **Workflow ID** (ex: `order-756e3a35-fa08-49e0-a413-bee8db9be541`).
4. **Status das Ordens**:
   * **`COMPLETED`**: O workflow terminou; confira seu resultado, pois ele também pode retornar uma mensagem de falha de negócio.
   * **`RUNNING`**: O workflow está atualmente em execução ou na fila de processamento.
   * **`FAILED` / `TERMINATED`**: O workflow falhou ou foi terminado; consulte o histórico. Terminação não garante que as compensações tenham sido executadas.
5. Clique sobre qualquer ID de workflow para visualizar o histórico detalhado de eventos, parâmetros de entrada/saída, tempos de resposta de cada atividade e árvore de execução de compensação.

---

## ⚖ Trade-offs de Arquitetura

| Decisão Arquitetural | Prós | Cons / Trade-offs |
| :--- | :--- | :--- |
| **SAGA via Orquestração (Temporal.io)** | Estado do fluxo explícito, visibilidade centralizada no portal, retentativas nativas, facilidade em compensações. | Dependência de um cluster externo (Temporal Server) e curva de aprendizado para definição de workflows/atividades. |
| **Transactional Outbox via Poller (`@Scheduled`)** | Simplicidade de implementação, não exige plugins adicionais no banco, funciona nativamente com JPA/Flyway. | O polling contínuo gera um leve consumo de CPU e latência (intervalo do agendador). Exige idempotência nos consumidores (entrega *at-least-once*). |
| **Debezium CDC (Alternativa ao Poller)** | Zero overhead de polling no banco de dados, streaming em tempo real via logs WAL do PostgreSQL. | Maior complexidade operacional e necessidade de mais componentes de infraestrutura (Kafka Connect, instâncias do Debezium). |
| **Publicação pela outbox** | Eventos permanecem pendentes se a publicação no tópico principal e na DLQ falhar. | Pode haver duplicatas após falhas; eventos na DLQ exigem tratamento separado e consumidores idempotentes. |

---

## 🔍 Resolução de Problemas (Troubleshooting)

### Problema 1: `curl: (7) Failed to connect to localhost:8080`
* **Causa**: A aplicação Spring Boot não iniciou ou ainda está em processo de inicialização no Docker.
* **Solução**: Verifique os logs com `docker-compose logs checkout-engine --tail=50` e aguarde a mensagem `Started CheckoutEngineApplication`.

### Problema 2: `Schema-validation: missing column [processed] in table [outbox_events]`
* **Causa**: A validação do Hibernate falhou porque o volume do PostgreSQL mantinha uma estrutura antiga da tabela sem a coluna `processed`.
* **Solução**: Limpe os volumes antigos do banco e suba a infraestrutura novamente:
  ```bash
  docker-compose down -v
  docker-compose up --build -d
  ```

### Problema 3: `Connection to postgres:5432 refused`
* **Causa**: O container do PostgreSQL ainda não estava pronto para aceitar conexões quando o Spring Boot iniciou o Flyway.
* **Solução**: Reinicie o container da aplicação:
  ```bash
  docker-compose restart checkout-engine
  ```
---

## 📝 Licença & Autoria 
* Projeto desenvolvido para fins educacionais e de demonstração de arquitetura de alta escala.
* **Autor**: Jean Barbosa ([@JTBCode86](https://github.com/JTBCode86)).
