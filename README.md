# MeliCore Checkout Engine

[![CI](https://github.com/JTBCode86/meli-core-engine/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/JTBCode86/meli-core-engine/actions/workflows/ci.yml)
![Java 21](https://img.shields.io/badge/Java-21-007396)
![Spring Boot 3.2.5](https://img.shields.io/badge/Spring%20Boot-3.2.5-6DB33F)
![Temporal](https://img.shields.io/badge/orquestra%C3%A7%C3%A3o-Temporal-0052CC)
![Cobertura mínima de linhas: 95%](https://img.shields.io/badge/cobertura%20m%C3%ADnima-95%25-2EA44F)

Protótipo de checkout assíncrono com Spring Boot, Temporal, PostgreSQL e Kafka. A aplicação reúne API, pedidos persistidos, interface de checkout e observabilidade para demonstrar orquestração SAGA e publicação de eventos por outbox.

> **Projeto demonstrativo independente:** a paleta é inspirada no Mercado Livre, mas o projeto não possui vínculo oficial. Estoque, pagamento, estorno e envio são simulados.

## Sumário

- [Estrutura do projeto](#estrutura-do-projeto)
- [Demonstração em ação](#-demonstração-em-ação)
- [Arquitetura](#arquitetura)
- [Execução](#execução)
- [API de checkout](#api-de-checkout)
- [Observabilidade](#observabilidade)
- [Testes e cobertura](#testes-e-cobertura)
- [CI e releases](#ci-e-releases)
- [Limitações e segurança](#limitações-e-segurança)
- [Solução de problemas](#solução-de-problemas)
- [Uso de IA e autoria](#uso-de-ia-e-autoria)

## Estrutura do projeto

```text
├── .github/workflows/    # CI e release
├── docs/                 # GIFs de demonstração
├── observability/        # configuração Prometheus e Grafana
├── src/main/java/        # API, segurança, pedidos, workflow e observabilidade
├── src/main/resources/   # configuração, migrações e interfaces
├── src/test/             # testes
├── tests/k6/             # teste de carga
├── docker-compose.yml
├── Dockerfile
└── pom.xml
```

## 🎥 Demonstração em Ação

Os GIFs de checkout e observabilidade são sequências de capturas de uma versão anterior da interface, sem a autenticação e o histórico atuais; não são gravações contínuas. A animação do fluxo é um esquema da arquitetura atual.

### Checkout e acompanhamento

Envio de um checkout pela interface e acompanhamento do resultado consultado no backend:

![Demonstração da interface de checkout e acompanhamento](docs/demo-checkout-interface.gif)

### Saúde e métricas

Dashboard antes e depois de um checkout, mostrando saúde dos serviços e contadores:

![Dashboard de saúde e métricas de checkout](docs/demo-saude-servicos.gif)

### Fluxo da informação

![Fluxo entre cliente, API, PostgreSQL, Temporal, outbox, Kafka e observabilidade](docs/fluxo-checkout-persistente.gif)

## Arquitetura

```mermaid
flowchart LR
    C[Cliente / interface] -->|POST com chave e autenticação| API[API Spring Boot]
    API -->|202 + Location| C
    C -->|GET status| API
    API -->|registra e consulta| ORD[(PostgreSQL: pedidos)]
    ORD -->|pedidos pendentes| R[Reconciliador]
    R -->|inicia e consulta| T[Temporal Server]
    R -->|atualiza status| ORD
    T <--> W[Worker e atividades SAGA]
    W -->|pagamento aprovado| DB[(PostgreSQL: outbox_events)]
    DB -->|polling a cada 5 s| P[Outbox Poller]
    P -->|publicação| K[Kafka: orders.events]
    P -->|falha de publicação| DLQ[Kafka: orders.dlq]
    API -->|resumo de saúde e métricas| D[Dashboard]
    M[Prometheus] -->|coleta métricas| API
    G[Grafana] -->|consulta métricas| M
```

1. A API autentica a conta local e registra o pedido e a chave de idempotência no PostgreSQL. Ela retorna `202 Accepted` e o endereço de consulta.
2. O reconciliador procura pedidos pendentes, inicia `OrderWorkflow` na fila `CHECKOUT_TASK_QUEUE` e grava o resultado no banco. Após uma interrupção, ele consulta o Temporal antes de tentar iniciar o mesmo identificador novamente.
3. O worker executa as atividades simuladas de reserva de estoque, pagamento e geração de etiqueta. Em falhas previstas, o workflow aciona compensações simuladas.
4. Pagamentos aprovados geram um evento `PAYMENT_APPROVED` na outbox. O poller publica no Kafka ou tenta a DLQ; se ambas as publicações falharem, o evento permanece pendente.
5. A interface consulta o pedido e seu histórico no banco. O dashboard consulta o resumo de observabilidade; Prometheus e Grafana permitem acompanhar métricas históricas.

**Tecnologias:** Java 21, Spring Boot, Temporal SDK, PostgreSQL, Flyway, Kafka, Resilience4j, Actuator, Micrometer, Prometheus, Grafana, JUnit, JaCoCo e k6.

## Execução

### Pré-requisitos

- Docker e Docker Compose.
- Java 21 e Maven para executar os testes localmente.
- `curl` ou outro cliente HTTP para testar a API.

### Iniciar os serviços

Configure uma senha local antes de iniciar. Por exemplo, no PowerShell:

```powershell
$env:MELICORE_DEMO_USERNAME = "demo"
$senha = Read-Host "Senha da conta local de demonstração" -AsSecureString
$env:MELICORE_DEMO_PASSWORD = [System.Net.NetworkCredential]::new("", $senha).Password
docker compose up --build -d
docker compose ps
```

O comando preserva os volumes existentes. A senha é obrigatória e não deve ser adicionada ao repositório. Aguarde a inicialização das dependências e consulte `http://localhost:8080/actuator/health`; o estado esperado é `UP`. Ao abrir a interface ou o dashboard, informe as credenciais da conta local na solicitação HTTP Basic do navegador.

| Serviço | Endereço |
|---|---|
| Interface de checkout | http://localhost:8080/checkout.html |
| Dashboard de saúde | http://localhost:8080/dashboard.html |
| Temporal UI | http://localhost:8233 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 |

O Grafana é provisionado com o dashboard **MeliCore Checkout Engine**. PostgreSQL, Kafka, Zookeeper e Temporal também são iniciados pelo Compose.

## API de checkout

As rotas da API exigem HTTP Basic. Operações de escrita exigem também um token CSRF obtido em `GET /api/v1/csrf`, junto com o cookie de sessão retornado. A autenticação local é apenas demonstrativa; não use HTTP Basic sem TLS fora de um ambiente local controlado.

### Criar checkout

Exemplo em PowerShell, na mesma sessão em que as variáveis foram configuradas:

```powershell
$bytes = [Text.Encoding]::UTF8.GetBytes("$($env:MELICORE_DEMO_USERNAME):$($env:MELICORE_DEMO_PASSWORD)")
$auth = "Basic " + [Convert]::ToBase64String($bytes)
$headers = @{ Authorization = $auth }
$csrf = Invoke-RestMethod -Uri "http://localhost:8080/api/v1/csrf" -Headers $headers -SessionVariable sessao
$headers[$csrf.headerName] = $csrf.token
$headers["Idempotency-Key"] = [guid]::NewGuid().ToString()
$body = @{ productId = "PROD-MELI-01"; quantity = 1; amount = 150.00 } | ConvertTo-Json
$resposta = Invoke-WebRequest -Method Post -Uri "http://localhost:8080/api/v1/checkout" `
    -Headers $headers -WebSession $sessao -ContentType "application/json" -Body $body
$resposta.Headers.Location
```

A resposta `202 Accepted` indica que o pedido foi registrado, não que o workflow terminou ou mesmo já foi iniciado. O cabeçalho `Location` aponta para a consulta. `quantity` e `amount`, quando fornecidos, devem ser positivos; valores omitidos recebem os padrões existentes da API. O valor monetário aceita até duas casas decimais.

`Idempotency-Key` é obrigatória: use uma chave nova para cada compra e reutilize a mesma chave e os mesmos dados em uma tentativa de reenvio. A chave aceita até 128 caracteres alfanuméricos, `.`, `_`, `~` ou `-`. Repetir a requisição retorna o mesmo identificador; reutilizar a chave com dados diferentes retorna `409 Conflict`. As chaves são associadas à conta autenticada.

### Consultar checkout

Use o endereço retornado em `Location` ou consulte pela interface:

```powershell
Invoke-RestMethod -Uri ("http://localhost:8080" + $resposta.Headers.Location) -Headers $headers
Invoke-RestMethod -Uri "http://localhost:8080/api/v1/checkout?page=0" -Headers $headers
```

O segundo comando retorna o histórico paginado da conta local. Exemplo de consulta individual:

```json
{
  "workflowId": "order-00000000-0000-0000-0000-000000000000",
  "status": "SUCCEEDED",
  "result": "SUCCESS - Pedido processado e etiqueta gerada: MELI-LABEL-EXEMPLO",
  "productId": "PROD-MELI-01",
  "quantity": 1,
  "amount": 150.00,
  "createdAt": "2026-01-01T10:00:00"
}
```

| Status | Significado |
|---|---|
| `PENDING` | Pedido registrado, aguardando início do workflow. |
| `PROCESSING` | Workflow em execução. |
| `SUCCEEDED` | Workflow concluído com sucesso de negócio. |
| `REJECTED` | Workflow concluído com recusa de negócio, como pagamento recusado. |
| `FAILED` | Workflow encerrado sem sucesso, como falha ou cancelamento. |
| `UNKNOWN` | Estado não pôde ser determinado; exige verificação manual. |

Identificador inválido retorna `400`; checkout inexistente ou de outra conta retorna `404`. O identificador da conta autenticada é usado como proprietário. O campo legado `customerId`, quando enviado, não determina o proprietário do pedido.

Pedidos e resultados reconciliados ficam no PostgreSQL. A recuperação de um workflow cujo início foi confirmado pelo Temporal, mas não salvo no banco, depende de o histórico ainda estar disponível no Temporal. Se um workflow já marcado como iniciado não for encontrado, o pedido recebe `UNKNOWN` e não é reiniciado automaticamente.

Se o histórico de um workflow iniciado desaparecer enquanto o pedido ainda estiver `PENDING`, o reconciliador não consegue distinguir essa situação de um workflow nunca iniciado e pode iniciá-lo novamente. Configure a retenção para superar as interrupções esperadas e trate essa limitação antes de integrar pagamentos reais.

Checkouts criados antes desta versão não possuem registro associado a uma conta e não aparecem nesta consulta ou no histórico. No Temporal UI, localize o workflow pelo identificador para inspecionar seu histórico. Um workflow `COMPLETED` pode conter uma recusa de negócio; consulte também seu resultado.

## Observabilidade

| Recurso | Endereço |
|---|---|
| Resumo agregado de saúde, negócio e JVM | http://localhost:8080/api/v1/observability/summary |
| Saúde (detalhes apenas para a conta autenticada) | http://localhost:8080/actuator/health |
| Liveness / readiness | `/actuator/health/liveness` / `/actuator/health/readiness` |
| Métricas para Prometheus | http://localhost:8080/actuator/prometheus |

O dashboard atualiza a cada cinco segundos. As métricas incluem checkouts aceitos, pagamentos por resultado, eventos da outbox e backlog pendente. O health da outbox sinaliza `DOWN` acima de `melicore.outbox.max-pending` (padrão: 1000).

## Testes e cobertura

```bash
mvn verify
```

O comando executa os testes e o JaCoCo; o build falha se a cobertura de linhas medida for inferior a **95%**. A classe de entrada `CheckoutEngineApplication` é excluída da medição. O relatório está em `target/site/jacoco/index.html`. Os testes usam H2, Kafka embarcado e ambiente de teste do Temporal quando aplicável. O selo de cobertura representa o limite configurado, não uma medição dinâmica.

O teste adicional de migração PostgreSQL é executado quando `MELICORE_TEST_POSTGRES_URL` e `MELICORE_TEST_POSTGRES_PASSWORD` são definidos. Use exclusivamente um banco descartável e vazio: o teste aplica migrações e insere registros.

Para executar o teste de carga com Docker, passe as variáveis de autenticação ao contêiner e use um shell compatível com redirecionamento:

```bash
docker run --rm -i \
  -e MELICORE_DEMO_USERNAME -e MELICORE_DEMO_PASSWORD \
  --add-host=host.docker.internal:host-gateway \
  grafana/k6 run - < tests/k6/k6-spike-test.js
```

O script usa até 50 usuários virtuais. Isso não comprova uma capacidade de produção ou meta de TPS.

## CI e releases

- `.github/workflows/ci.yml`: testes, gate de cobertura, relatórios e build da imagem Docker em pushes e PRs para `main`.
- `.github/workflows/release.yml`: uma tag `vX.Y.Z` dispara verificação, publicação da imagem no GHCR e criação de uma GitHub Release com o JAR. A release não constitui, por si só, um deploy.

## Limitações e segurança

- Há uma única conta local de demonstração, com HTTP Basic e CSRF; não há cadastro, papéis separados, TLS ou provedor de identidade. Os endpoints de health e Prometheus permanecem sem autenticação. Temporal UI, Grafana e demais serviços do Compose não são protegidos por essa conta. Mantenha todo o ambiente em rede controlada; não o exponha em produção.
- A alteração de um pedido real e seu evento não são gravados juntos; a implementação atual ilustra a outbox, mas não demonstra essa atomicidade.
- Pode haver publicações duplicadas após falhas entre Kafka e banco; consumidores precisam ser idempotentes. Uma publicação bem-sucedida na DLQ é marcada como processada. Não há consumidor ou reprocessamento da DLQ neste projeto.
- O SDK OpenTelemetry e o exportador OTLP estão configurados, mas o Compose não inclui coletor e o código não demonstra propagação de traces ponta a ponta.
- A interface demonstra o fluxo: não há catálogo, cadastro individual de clientes ou integração real com serviços de pagamento, estoque e logística.

## Solução de problemas

- **API não responde:** verifique `docker compose ps` e `docker compose logs --tail=50 checkout-engine`.
- **Dependências ainda inicializando:** inspecione os logs de PostgreSQL, Kafka e Temporal. Depois que estiverem prontos, reinicie os serviços que falharam com `docker compose restart <serviço>`.
- **Erro de migração do banco:** verifique os logs e a compatibilidade do schema. Os volumes contêm dados persistentes; faça backup antes de qualquer procedimento de limpeza.

## Uso de IA e autoria

O GitHub Copilot foi utilizado como assistente no desenvolvimento e na documentação. A aplicação não integra modelos de IA em tempo de execução; decisões e validações permanecem sob responsabilidade dos mantenedores.

Projeto educacional de [Jean Barbosa](https://github.com/JTBCode86).
