# MeliCore Checkout Engine

[![CI](https://github.com/JTBCode86/meli-core-engine/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/JTBCode86/meli-core-engine/actions/workflows/ci.yml)
![Java 21](https://img.shields.io/badge/Java-21-007396)
![Spring Boot 3.2.5](https://img.shields.io/badge/Spring%20Boot-3.2.5-6DB33F)
![Temporal](https://img.shields.io/badge/orquestra%C3%A7%C3%A3o-Temporal-0052CC)
![Cobertura mínima de linhas: 95%](https://img.shields.io/badge/cobertura%20m%C3%ADnima-95%25-2EA44F)

Protótipo de checkout assíncrono com Spring Boot, Temporal, PostgreSQL e Kafka. A aplicação reúne API, interface de checkout e observabilidade para demonstrar orquestração SAGA e publicação de eventos por outbox.

> **Projeto demonstrativo independente:** a paleta é inspirada no Mercado Livre, mas o projeto não possui vínculo oficial. Estoque, pagamento, estorno e envio são simulados.

## Sumário

- [Demonstração em ação](#-demonstração-em-ação)
- [Arquitetura](#arquitetura)
- [Execução](#execução)
- [API de checkout](#api-de-checkout)
- [Observabilidade](#observabilidade)
- [Testes e cobertura](#testes-e-cobertura)
- [CI e releases](#ci-e-releases)
- [Estrutura do projeto](#estrutura-do-projeto)
- [Limitações e segurança](#limitações-e-segurança)
- [Solução de problemas](#solução-de-problemas)
- [Uso de IA e autoria](#uso-de-ia-e-autoria)

## 🎥 Demonstração em Ação

Os GIFs de checkout e observabilidade são sequências de capturas do ambiente local, não gravações contínuas. A animação de arquitetura é esquemática.

### Checkout e acompanhamento

Envio de um checkout pela interface e acompanhamento do resultado consultado no backend:

![Demonstração da interface de checkout e acompanhamento](docs/demo-checkout-interface.gif)

### Saúde e métricas

Dashboard antes e depois de um checkout, mostrando saúde dos serviços e contadores:

![Dashboard de saúde e métricas de checkout](docs/demo-saude-servicos.gif)

### Fluxo da informação

![Fluxo entre cliente, API, Temporal, outbox, Kafka e observabilidade](docs/fluxo-checkout-observabilidade.gif)

## Arquitetura

```mermaid
flowchart LR
    C[Cliente / interface] -->|POST checkout| API[API Spring Boot]
    API -->|202 + Location| C
    C -->|GET status| API
    API -->|inicia e consulta| T[Temporal Server]
    T <--> W[Worker e atividades SAGA]
    W -->|pagamento aprovado| DB[(PostgreSQL: outbox_events)]
    DB -->|polling a cada 5 s| P[Outbox Poller]
    P -->|publicação| K[Kafka: orders.events]
    P -->|falha de publicação| DLQ[Kafka: orders.dlq]
    API -->|resumo de saúde e métricas| D[Dashboard]
    M[Prometheus] -->|coleta métricas| API
    G[Grafana] -->|consulta métricas| M
```

1. A API inicia `OrderWorkflow` na fila `CHECKOUT_TASK_QUEUE` e retorna `202 Accepted` com o identificador do workflow.
2. O worker executa as atividades simuladas de reserva de estoque, pagamento e geração de etiqueta. Em falhas previstas, o workflow aciona compensações simuladas.
3. Pagamentos aprovados geram um evento `PAYMENT_APPROVED` na outbox. O poller publica no Kafka ou tenta a DLQ; se ambas as publicações falharem, o evento permanece pendente.
4. A interface consulta o resultado pelo identificador. O dashboard consulta o resumo de observabilidade; Prometheus e Grafana permitem acompanhar métricas históricas.

**Tecnologias:** Java 21, Spring Boot, Temporal SDK, PostgreSQL, Flyway, Kafka, Resilience4j, Actuator, Micrometer, Prometheus, Grafana, JUnit, JaCoCo e k6.

## Execução

### Pré-requisitos

- Docker e Docker Compose.
- Java 21 e Maven para executar os testes localmente.
- `curl` ou outro cliente HTTP para testar a API.

### Iniciar os serviços

```bash
docker compose up --build -d
docker compose ps
```

O comando preserva os volumes existentes. Aguarde a inicialização das dependências e consulte `http://localhost:8080/actuator/health`; o estado esperado é `UP`.

| Serviço | Endereço |
|---|---|
| Interface de checkout | http://localhost:8080/checkout.html |
| Dashboard de saúde | http://localhost:8080/dashboard.html |
| Temporal UI | http://localhost:8233 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 |

O Grafana é provisionado com o dashboard **MeliCore Checkout Engine**. PostgreSQL, Kafka, Zookeeper e Temporal também são iniciados pelo Compose.

## API de checkout

### Criar checkout

```bash
curl -i -X POST http://localhost:8080/api/v1/checkout \
  -H "Content-Type: application/json" \
  -d '{"productId":"PROD-MELI-01","quantity":1,"amount":150.00}'
```

A resposta `202 Accepted` indica que o workflow foi iniciado, não que o pagamento terminou. O corpo contém o identificador e o cabeçalho `Location` aponta para a consulta. `quantity` e `amount`, quando fornecidos, devem ser positivos. Valores omitidos recebem os padrões existentes da API.

No PowerShell, use `curl.exe` em vez de `curl` e adapte o escape do JSON ao shell, ou envie o corpo com `Invoke-RestMethod`.

### Consultar checkout

Use o endereço retornado em `Location` ou consulte pela interface:

```bash
curl "http://localhost:8080/api/v1/checkout/order-<uuid>"
```

Exemplo de resposta:

```json
{
  "workflowId": "order-00000000-0000-0000-0000-000000000000",
  "status": "SUCCEEDED",
  "result": "SUCCESS - Pedido processado e etiqueta gerada: MELI-LABEL-EXEMPLO"
}
```

| Status | Significado |
|---|---|
| `PROCESSING` | Workflow em execução. |
| `SUCCEEDED` | Workflow concluído com sucesso de negócio. |
| `REJECTED` | Workflow concluído com recusa de negócio, como pagamento recusado. |
| `FAILED` | Workflow encerrado sem sucesso, como falha ou cancelamento. |

Identificador inválido retorna `400`, checkout inexistente `404` e indisponibilidade do Temporal `503`. A consulta depende da retenção do histórico do Temporal e não é uma listagem persistente de pedidos. O `customerId` aceito pelo contrato anterior não é persistido nem usado para identificar o comprador.

No Temporal UI, localize o workflow pelo identificador para inspecionar seu histórico. Um workflow `COMPLETED` pode conter uma recusa de negócio; consulte também seu resultado.

## Observabilidade

| Recurso | Endereço |
|---|---|
| Resumo agregado de saúde, negócio e JVM | http://localhost:8080/api/v1/observability/summary |
| Saúde detalhada | http://localhost:8080/actuator/health |
| Liveness / readiness | `/actuator/health/liveness` / `/actuator/health/readiness` |
| Métricas para Prometheus | http://localhost:8080/actuator/prometheus |

O dashboard atualiza a cada cinco segundos. As métricas incluem checkouts aceitos, pagamentos por resultado, eventos da outbox e backlog pendente. O health da outbox sinaliza `DOWN` acima de `melicore.outbox.max-pending` (padrão: 1000).

## Testes e cobertura

```bash
mvn verify
```

O comando executa os testes e o JaCoCo; o build falha se a cobertura de linhas medida for inferior a **95%**. A classe de entrada `CheckoutEngineApplication` é excluída da medição. O relatório está em `target/site/jacoco/index.html`. Os testes usam H2, Kafka embarcado e ambiente de teste do Temporal quando aplicável. O selo de cobertura representa o limite configurado, não uma medição dinâmica.

Para executar o teste de carga com Docker, em um shell compatível com redirecionamento:

```bash
docker run --rm -i \
  --add-host=host.docker.internal:host-gateway \
  grafana/k6 run - < tests/k6/k6-spike-test.js
```

O script usa até 50 usuários virtuais. Isso não comprova uma capacidade de produção ou meta de TPS.

## CI e releases

- `.github/workflows/ci.yml`: testes, gate de cobertura, relatórios e build da imagem Docker em pushes e PRs para `main`.
- `.github/workflows/release.yml`: uma tag `vX.Y.Z` dispara verificação, publicação da imagem no GHCR e criação de uma GitHub Release com o JAR. A release não constitui, por si só, um deploy.

## Estrutura do projeto

```text
├── .github/workflows/    # CI e release
├── docs/                 # GIFs de demonstração
├── observability/        # configuração Prometheus e Grafana
├── src/main/java/        # API, workflow, outbox e observabilidade
├── src/main/resources/   # configuração, migrações e interfaces
├── src/test/             # testes
├── tests/k6/             # teste de carga
├── docker-compose.yml
├── Dockerfile
└── pom.xml
```

## Limitações e segurança

- O sistema não implementa autenticação ou autorização. Checkout, consulta, dashboards e endpoints de observabilidade devem permanecer em ambiente controlado até serem protegidos.
- A alteração de um pedido real e seu evento não são gravados juntos; a implementação atual ilustra a outbox, mas não demonstra essa atomicidade.
- Pode haver publicações duplicadas após falhas entre Kafka e banco; consumidores precisam ser idempotentes. Uma publicação bem-sucedida na DLQ é marcada como processada. Não há consumidor ou reprocessamento da DLQ neste projeto.
- O SDK OpenTelemetry e o exportador OTLP estão configurados, mas o Compose não inclui coletor e o código não demonstra propagação de traces ponta a ponta.
- A interface demonstra o fluxo: não há catálogo, identidade de cliente, histórico de pedidos ou integração real com serviços de pagamento, estoque e logística.

## Solução de problemas

- **API não responde:** verifique `docker compose ps` e `docker compose logs --tail=50 checkout-engine`.
- **Dependências ainda inicializando:** inspecione os logs de PostgreSQL, Kafka e Temporal. Depois que estiverem prontos, reinicie os serviços que falharam com `docker compose restart <serviço>`.
- **Erro de migração do banco:** verifique os logs e a compatibilidade do schema. Os volumes contêm dados persistentes; faça backup antes de qualquer procedimento de limpeza.

## Uso de IA e autoria

O GitHub Copilot foi utilizado como assistente no desenvolvimento e na documentação. A aplicação não integra modelos de IA em tempo de execução; decisões e validações permanecem sob responsabilidade dos mantenedores.

Projeto educacional de [Jean Barbosa](https://github.com/JTBCode86).
