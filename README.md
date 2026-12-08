# MeliCore Checkout Engine

[![CI](https://github.com/JTBCode86/meli-core-engine/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/JTBCode86/meli-core-engine/actions/workflows/ci.yml)
![Java 21](https://img.shields.io/badge/Java-21-007396)
![Spring Boot 3.2.5](https://img.shields.io/badge/Spring%20Boot-3.2.5-6DB33F)
![Temporal](https://img.shields.io/badge/orquestra%C3%A7%C3%A3o-Temporal-0052CC)
![Cobertura mínima de linhas: 95%](https://img.shields.io/badge/cobertura%20m%C3%ADnima-95%25-2EA44F)

Protótipo de checkout assíncrono com Spring Boot, Temporal, PostgreSQL e Kafka, criado no contexto do bootcamp Desenvolva+ Semi Senior do Mercado Livre. A aplicação reúne API, pedidos persistidos, interface de checkout e observabilidade para demonstrar orquestração SAGA e publicação de eventos por outbox.

> **Projeto demonstrativo independente:** a paleta é inspirada no Mercado Livre, mas o projeto não possui vínculo oficial. Estoque, pagamento, estorno e envio são simulados.

## Sumário

- [Estrutura do projeto](#estrutura-do-projeto)
- [Demonstração em ação](#-demonstração-em-ação)
- [Arquitetura](#arquitetura)
- [Trade-offs arquiteturais](#trade-offs-arquiteturais)
- [Execução](#execução)
- [API de checkout](#api-de-checkout)
- [Eventos e operação da DLQ](#eventos-e-operação-da-dlq)
- [Observabilidade](#observabilidade)
- [Testes e cobertura](#testes-e-cobertura)
- [CI e releases](#ci-e-releases)
- [Limitações e segurança](#limitações-e-segurança)
- [Caminho para produção](#caminho-para-produção)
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

Os GIFs mostram capturas ilustrativas da interface atual com dados simulados; não são gravações contínuas nem demonstram a autenticação ou o funcionamento real do backend. Para o fluxo completo, consulte o diagrama de arquitetura abaixo.

### Checkout e acompanhamento

Capturas ilustrativas do checkout, acompanhamento e página Sobre:

![Demonstração da interface de checkout e acompanhamento](docs/demo-checkout-interface.gif)

### Saúde e métricas

Capturas ilustrativas dos indicadores e gráficos do dashboard:

![Dashboard de saúde e métricas de checkout](docs/demo-saude-servicos.gif)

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
    W -->|pagamento / estorno e evento na mesma transação| DB[(PostgreSQL: pedidos e outbox)]
    DB -->|polling a cada 5 s| P[Outbox Poller]
    P -->|publicação| K[Kafka: orders.events]
    P -->|falha de publicação| DLQ[Kafka: orders.dlq]
    K --> L[Consumidor de pagamentos]
    L -->|deduplicação e projeção transacionais| PROJ[(PostgreSQL: projeção de pagamentos)]
    L -->|falha após retries| DLQ
    ADM[Operador autenticado] -->|replay manual por partição e offset| DLQ
    DLQ -->|republicação solicitada| K
    API -->|resumo de saúde e métricas| D[Dashboard]
    M[Prometheus] -->|coleta métricas| API
    G[Grafana] -->|consulta métricas| M
    M -->|alertas| AM[Alertmanager]
    AM -->|webhook local| AR[Receptor de demonstração]
    API -.->|traces OTLP| J[Jaeger]
    R -.->|traces OTLP| J
    W -.->|traces OTLP| J
    P -.->|traces OTLP| J
    L -.->|traces OTLP| J
```

1. A API autentica a conta local e registra o pedido e a chave de idempotência no PostgreSQL. Ela retorna `202 Accepted` e o endereço de consulta.
2. O reconciliador procura pedidos pendentes, inicia `OrderWorkflow` na fila `CHECKOUT_TASK_QUEUE` e grava o resultado no banco. Após uma interrupção, consulta o Temporal antes de tentar iniciar o mesmo identificador novamente. Em workflows encerrados com falha, também reconcilia o pagamento local.
3. O worker executa as atividades simuladas de reserva de estoque, pagamento e geração de etiqueta. Em falhas previstas, o workflow aciona compensações simuladas.
4. A aprovação ou o estorno atualiza o estado de pagamento do pedido e grava o evento correspondente na mesma transação PostgreSQL. Cada poller bloqueia até 25 eventos pendentes com `FOR UPDATE SKIP LOCKED` e publica no Kafka ou tenta a DLQ; se ambas as publicações falharem, o evento permanece pendente e aguarda pelo menos 30 segundos desde a tentativa antes de ser elegível novamente.
5. O consumidor valida e deduplica os eventos, mantendo uma projeção persistente de pagamentos. Falhas após novas tentativas vão para a DLQ; o replay é manual.
6. A interface consulta o pedido e seu histórico no banco. O dashboard consulta o resumo de observabilidade; Prometheus e Grafana permitem acompanhar métricas históricas. A projeção é interna e não é exibida nessa interface.

**Tecnologias:** Java 21, Spring Boot, Temporal SDK, PostgreSQL, Flyway, Kafka, Resilience4j, Actuator, Micrometer, OpenTelemetry, Jaeger, Prometheus, Alertmanager, Grafana, JUnit, JaCoCo e k6.

## Trade-offs arquiteturais

| Decisão | Benefício | Custo e limite |
|---|---|---|
| Checkout assíncrono com Temporal | Desacopla a resposta HTTP das etapas e permite retentativas e compensações. | Exige acompanhamento posterior, operação do Temporal e retenção adequada do histórico; o caso `PENDING` sem histórico permanece ambíguo. |
| Pedido e evento na outbox em uma transação | Evita confirmar localmente uma aprovação ou estorno sem registrar seu evento. | O polling adiciona latência; PostgreSQL e Kafka não formam uma transação única. |
| Outbox em lotes com `FOR UPDATE SKIP LOCKED` | Pollers concorrentes usam lotes distintos sem esperar por linhas já bloqueadas; falhas aguardam 30 segundos e não impedem eventos ainda não tentados. | Cada transação mantém até 25 bloqueios durante chamadas ao Kafka; o intervalo é fixo, sem jitter ou limite de tentativas. Não garante ordem global nem entrega única. |
| Entrega at-least-once e consumidor idempotente | Permite repetir publicações e protege a projeção local contra duplicatas. | Há consistência eventual e possível duplicação; efeitos externos ainda precisam de idempotência própria. |
| Bloqueio pessimista por pedido | Serializa tentativas locais de pagamento e reconciliação. | Mantém a transação e o bloqueio durante a chamada simulada, reduzindo concorrência; não resolve falhas entre provedor e commit. |
| DLQ com replay manual | Preserva mensagens problemáticas e exige intervenção deliberada. | Demanda monitoramento e operação humana; replay sem correção pode falhar novamente e não possui auditoria ou papéis dedicados. |
| Contexto W3C persistido com pedido e evento | Conecta spans através dos intervalos assíncronos e de reinicializações. | Acrescenta metadados ao banco e acopla a correlação à retenção dos registros; mensagens legadas sem contexto iniciam novo trace. |
| Jaeger local em memória | Permite inspecionar traces sem infraestrutura adicional. | Traces são voláteis; amostragem, exportação em lote e falhas do coletor podem deixar rastros incompletos. |
| Integrações e segurança demonstrativas | Facilita execução e aprendizado sem dependência de provedores reais. | Não representa cobrança, estorno, estoque ou logística reais, nem oferece identidade, autorização e isolamento adequados à produção. |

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
| Sobre o projeto | http://localhost:8080/sobre.html |
| Temporal UI | http://localhost:8233 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 |
| Jaeger (traces locais) | http://localhost:16686 |

O Grafana é provisionado com o dashboard **MeliCore Checkout Engine**. PostgreSQL, Kafka, Zookeeper e Temporal também são iniciados pelo Compose.

O dashboard da aplicação mostra gráficos da última hora: taxas de checkouts e pagamentos por minuto (calculadas em janela de cinco minutos) e eventos pendentes na outbox. Os dados vêm do Prometheus e são atualizados a cada minuto; séries ainda não coletadas aparecem como sem dados. A pendência usa o maior valor entre instâncias, supondo que compartilham o mesmo banco. Se o Prometheus estiver indisponível, os indicadores atuais continuam funcionando e o histórico informa a falha. Fora do Compose, configure `MELICORE_OBSERVABILITY_PROMETHEUS_URL` quando o Prometheus não estiver em `http://localhost:9090`.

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
  "paymentStatus": "APPROVED",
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

`paymentStatus` informa o estado local do pagamento: `PENDING`, `APPROVED`, `DECLINED`, `REFUNDED` ou `REVIEW`. Quando o workflow termina com falha, o reconciliador estorna automaticamente uma aprovação registrada, de forma simulada. Se não houver decisão registrada, ele marca `REVIEW` para análise manual; isso é conservador e também pode ocorrer se o pagamento nem chegou a ser iniciado. O mesmo tratamento alcança pedidos antigos com status `FAILED` e pagamento pendente ou aprovado. A interface destaca os estados `REVIEW` e `REFUNDED`.

Pedidos e resultados reconciliados ficam no PostgreSQL. A recuperação de um workflow cujo início foi confirmado pelo Temporal, mas não salvo no banco, depende de o histórico ainda estar disponível no Temporal. Se um workflow já marcado como iniciado não for encontrado, o pedido recebe `UNKNOWN` e não é reiniciado automaticamente.

Se o histórico de um workflow iniciado desaparecer enquanto o pedido ainda estiver `PENDING`, o reconciliador não consegue distinguir essa situação de um workflow nunca iniciado e pode iniciá-lo novamente. Configure a retenção para superar as interrupções esperadas e trate essa limitação antes de integrar pagamentos reais.

Checkouts criados antes desta versão não possuem registro associado a uma conta e não aparecem nesta consulta ou no histórico. No Temporal UI, localize o workflow pelo identificador para inspecionar seu histórico. Um workflow `COMPLETED` pode conter uma recusa de negócio; consulte também seu resultado.

## Eventos e operação da DLQ

O poller envia eventos com identificador, tipo e chave do pedido para `orders.events`. Uma falha de publicação leva à tentativa em `orders.dlq`; se esta também falhar, o registro continua pendente na outbox. O consumidor tenta novamente o processamento em caso de falha e, após três novas tentativas com intervalo de dois segundos, envia a mensagem à DLQ. Se a publicação na DLQ falhar, a falha é propagada.

Quando os dois envios da outbox falham, a próxima tentativa fica inelegível por 30 segundos, medidos pelo relógio do PostgreSQL. O poller continua executando a cada cinco segundos e pode processar outros eventos. Não há jitter nem limite de tentativas; uma transação que falhe antes do commit não persiste a espera.

O processamento grava o identificador do evento e a projeção na mesma transação. Duplicatas com o mesmo conteúdo não alteram a projeção; reutilização de identificador com dados diferentes é rejeitada. Uma aprovação atrasada não reverte um estorno. Eventos antigos sem identificador no cabeçalho usam um identificador derivado do tipo e do pedido.

Para reprocessar, primeiro identifique a partição e o offset no Kafka e investigue e corrija a causa. Depois use a sessão autenticada e o token CSRF obtidos no exemplo de checkout:

```powershell
$replay = @{ partition = 0; offset = 123 } | ConvertTo-Json
Invoke-WebRequest -Method Post -Uri "http://localhost:8080/api/v1/admin/dlq/replay" `
    -Headers $headers -WebSession $sessao -ContentType "application/json" -Body $replay
```

`202 Accepted` confirma a republicação, não o processamento da projeção. O replay preserva chave, conteúdo e cabeçalhos de identidade; não remove a mensagem da DLQ nem avança offsets da DLQ. Partição ou offset inexistentes retornam `404`; indisponibilidade ou confirmação incerta retornam `503`. Repetir uma operação com confirmação incerta pode publicar duplicatas. Uma mensagem inválida reenviada sem correção pode retornar à DLQ.

## Observabilidade

| Recurso | Endereço |
|---|---|
| Resumo agregado de saúde, negócio e JVM | http://localhost:8080/api/v1/observability/summary |
| Saúde (detalhes apenas para a conta autenticada) | http://localhost:8080/actuator/health |
| Liveness / readiness | `/actuator/health/liveness` / `/actuator/health/readiness` |
| Métricas para Prometheus | http://localhost:8080/actuator/prometheus |

O dashboard atualiza a cada cinco segundos. As métricas incluem checkouts aceitos, pagamentos por resultado, eventos da outbox e backlog pendente. O health da outbox sinaliza `DOWN` acima de `melicore.outbox.max-pending` (padrão: 1000).

### Alertas operacionais

O Prometheus avalia as regras de `observability/alerts.yml` a cada 30 segundos. Elas aparecem em http://localhost:9090/alerts; o Grafana apresenta a contagem de alertas ativos e as publicações na DLQ por origem.

| Alerta | Condição didática | Ação inicial |
|---|---|---|
| `CheckoutTargetDown` | Coleta do checkout falha por 1 minuto. | Verificar aplicação, rede e endpoint de métricas. |
| `OutboxPending` | A quantidade pendente permanece acima de zero por 2 minutos. | Verificar poller, banco e Kafka. |
| `OutboxBacklogUnavailable` | A coleta funciona, mas a métrica de backlog está ausente ou é `NaN` por 1 minuto. | Verificar o banco e a coleta de métricas da aplicação. |
| `OutboxPublishFailed` | A outbox falha ao publicar tanto no tópico principal quanto na DLQ nos últimos 5 minutos. | Verificar Kafka e logs do poller; o evento continua pendente. |
| `DeadLetterPublished` | A outbox ou o consumidor publica na DLQ nos últimos 5 minutos. | Investigar o evento antes de fazer replay manual. |

Os limiares são exemplos, não objetivos de serviço. Um backlog continuamente positivo pode representar eventos diferentes e não mede a idade do mais antigo. O alerta de DLQ mede **publicações recentes**, não o número de mensagens ainda não resolvidas; o replay não remove mensagens da DLQ. As contagens são locais à aplicação e podem incluir duplicatas ou perder incrementos entre coletas e reinicializações. Se o banco estiver indisponível, a medição do backlog pode ficar indisponível mesmo com a coleta HTTP funcionando.

O Alertmanager recebe os alertas do Prometheus e envia notificações de disparo e resolução ao receptor HTTP local. Veja http://localhost:9093 e `docker compose logs alert-receiver`; o receptor registra apenas nome, estado, job e instância. É uma demonstração local, não uma notificação para uma pessoa ou serviço externo: para isso, configure um receiver apropriado em `observability/alertmanager.yml` com gestão segura de credenciais, TLS e rede. A própria indisponibilidade do Prometheus ou Alertmanager não é detectada por essas regras. Antes de produção, defina limiares, roteamento, responsáveis, monitoramento externo e procedimentos de resposta.

#### Procedimento de resposta

1. Em Prometheus `/alerts`, identifique o alerta, a instância e o horário. Confira também a saúde e os logs, sem expor payloads ou credenciais. Para o ambiente local, use `docker compose ps` e `docker compose logs --tail=100 checkout-engine`.
2. Para `CheckoutTargetDown`, verifique se a aplicação e `/actuator/prometheus` estão acessíveis. Para `OutboxBacklogUnavailable`, verifique o banco e a métrica. Para `OutboxPending` ou `OutboxPublishFailed`, verifique PostgreSQL, Kafka e os logs do poller; acompanhe o backlog antes e depois da recuperação. Com várias instâncias apontando para o mesmo banco, não some os gauges de backlog: cada instância consulta a mesma tabela.
3. Para `DeadLetterPublished`, identifique a mensagem, partição e offset por meio de ferramentas Kafka autorizadas. Investigue e corrija a causa antes de usar o replay manual descrito em [Eventos e operação da DLQ](#eventos-e-operação-da-dlq). Não marque registros da outbox como processados nem remova mensagens para silenciar alertas.
4. Confirme a retomada do processamento e o estado do pedido ou da projeção; lembre que o replay só confirma a republicação. Observe o alerta até sua resolução e registre a investigação. O encerramento do alerta de DLQ após cinco minutos não comprova que todas as mensagens foram tratadas.

### Tracing distribuído

No Compose, o checkout envia spans via OTLP ao Jaeger local. Acesse `http://localhost:16686`, selecione o serviço `melicore-checkout-engine` e busque os traces após criar um checkout. O fluxo instrumentado inclui `checkout.request`, `checkout.workflow.start`, `checkout.payment` ou `checkout.refund`, `outbox.publish` e `payment.project`. Os dois últimos usam os cabeçalhos W3C `traceparent` e `tracestate` no Kafka; o replay da DLQ preserva esses cabeçalhos.

Como o pedido é processado depois da resposta HTTP, o contexto W3C é armazenado no pedido e no evento da outbox. O início do workflow atualiza o contexto do pedido, usado depois pelas atividades de pagamento; isso **não** instrumenta internamente o servidor Temporal, as atividades de estoque e envio ou as consultas SQL. Pedidos e eventos anteriores à migração, sem contexto, iniciam traces independentes. Requisições repetidas pela mesma chave mantêm o contexto do pedido original.

O projeto não adiciona dados de cliente, valores ou credenciais aos atributos dos spans, nem propaga baggage. Cabeçalhos `tracestate` recebidos de clientes externos são metadados fornecidos por terceiros e podem conter informações arbitrárias: não os considere confiáveis. O Jaeger usa memória, não tem autenticação e deve ser usado apenas localmente; os traces desaparecem ao reiniciar. A exportação em lote é assíncrona, portanto pode levar alguns instantes e não é garantida em falhas ou encerramentos abruptos.

## Testes e cobertura

```bash
mvn verify
```

O comando executa os testes e o JaCoCo; o build falha se a cobertura de linhas medida for inferior a **95%**. A classe de entrada `CheckoutEngineApplication` é excluída da medição. O relatório está em `target/site/jacoco/index.html`. Os testes usam H2, Kafka embarcado e ambiente de teste do Temporal quando aplicável. O selo de cobertura representa o limite configurado, não uma medição dinâmica.

As regras de alerta são verificadas no CI com `promtool`, incluindo disparo, recuperação e reinício de contador. Para executá-las localmente com Docker:

```powershell
docker run --rm -v "${PWD}\observability:/etc/prometheus:ro" --entrypoint promtool prom/prometheus:v2.53.0 check config /etc/prometheus/prometheus.yml
docker run --rm -v "${PWD}\observability:/etc/prometheus:ro" --entrypoint promtool prom/prometheus:v2.53.0 test rules /etc/prometheus/alerts.test.yml
docker run --rm -v "${PWD}\observability:/etc/alertmanager:ro" --entrypoint amtool prom/alertmanager:v0.27.0 check-config /etc/alertmanager/alertmanager.yml
docker run --rm -v "${PWD}\observability:/app:ro" -w /app node:22-alpine node --test alert-receiver.test.js
```

`bash tests/alerting/smoke.sh` cria sua própria rede e contêineres e verifica as notificações de disparo e resolução desde o Prometheus até o receptor, simulando indisponibilidade e recuperação do target; não interrompe os serviços existentes.

Os testes de recuperação exercitam:

- Kafka: um produtor aponta para um endpoint local que não responde; após falhas no tópico principal e na DLQ, o evento permanece na outbox e é publicado usando outro produtor conectado ao Kafka embarcado.
- Temporal: um cliente aponta para um endpoint local que não responde; o pedido permanece pendente e depois é reconciliado usando o ambiente de teste do Temporal.
- Banco: uma falha de aquisição de conexão é injetada no H2, tanto na criação de checkout quanto no processamento de evento. Neste último caso, após as tentativas, o evento vai à DLQ e o replay manual, repetido após a recuperação, preserva a projeção e a deduplicação.

Esses cenários usam dependências isoladas ou falhas injetadas, sem interromper os serviços do Compose.

Há também testes optativos de recuperação com PostgreSQL 15, Kafka e Temporal reais em contêineres descartáveis criados pelo Testcontainers. Os cenários de pausa verificam recuperação do Kafka, do Temporal e do PostgreSQL, incluindo replay idempotente da DLQ. Outros testes verificam a divisão de 26 eventos entre dois pollers concorrentes e a progressão de eventos ainda não tentados após falhas no lote anterior. Um teste adicional encerra abruptamente o PostgreSQL após a confirmação do Kafka e antes do commit: após reiniciar o mesmo contêiner, verifica a outbox pendente, a republicação e a deduplicação na projeção. Os testes usam timeouts reduzidos no produtor Kafka e no cliente PostgreSQL para tornar as falhas observáveis.

Para executá-los localmente, com Docker disponível:

```powershell
$env:MELICORE_REAL_RECOVERY_TESTS = "true"
mvn -B -ntp "-Dtest=RealServiceRecoveryIntegrationTest" test
Remove-Item Env:MELICORE_REAL_RECOVERY_TESTS
```

O CI também executa esses cenários separadamente. Além do crash do PostgreSQL, um teste encerra abruptamente uma JVM de teste após confirmação Kafka e antes do commit e inicia outra JVM para republicar o evento; o consumidor verifica a deduplicação. O poller é chamado diretamente em uma transação nos processos de teste. O teste concorrente de lotes usa dois pollers no mesmo processo, com transações separadas. Não são testadas perda de disco ou host, reinicialização de Kafka ou Temporal, nem alta disponibilidade de múltiplas instalações.

O teste adicional de migração PostgreSQL é executado no CI e, localmente, quando `MELICORE_TEST_POSTGRES_URL` e `MELICORE_TEST_POSTGRES_PASSWORD` são definidos. Use exclusivamente um banco descartável e vazio: o teste aplica migrações e insere registros.

Para executar o teste de carga com Docker, passe as variáveis de autenticação ao contêiner e use um shell compatível com redirecionamento:

```bash
docker run --rm -i \
  -e MELICORE_DEMO_USERNAME -e MELICORE_DEMO_PASSWORD \
  --add-host=host.docker.internal:host-gateway \
  grafana/k6 run - < tests/k6/k6-spike-test.js
```

O script usa até 50 usuários virtuais e verifica taxa de falhas HTTP, p95 e checks; não comprova uma capacidade de produção ou meta de TPS.

Há ainda um teste de carga optativo no CI com aplicação em JVM própria e serviços descartáveis: 80 requisições de criação, oito clientes concorrentes, pelo menos 76 respostas `202` e p95 abaixo de 3 segundos. Ele mede apenas a aceitação HTTP neste ambiente, não a conclusão dos workflows nem throughput sustentado. Para executá-lo localmente:

```powershell
$env:MELICORE_REAL_RECOVERY_TESTS = "true"
$env:MELICORE_LOAD_TESTS = "true"
mvn -B -ntp "-Dtest=RealServiceRecoveryIntegrationTest#isolatedConcurrentCheckoutLoadMeetsDidacticThresholds" test
Remove-Item Env:MELICORE_REAL_RECOVERY_TESTS, Env:MELICORE_LOAD_TESTS
```

### Implantação entre versões da outbox

Versões anteriores à coordenação não respeitam `SKIP LOCKED`: não execute pollers antigos e novos simultaneamente no mesmo banco. Para a atualização didática, interrompa todas as instâncias antigas e confirme seu encerramento; inicie a nova versão, aguarde o Flyway aplicar as migrações e confirme saúde, backlog e publicação antes de adicionar outras instâncias novas. Haverá indisponibilidade durante a troca. O poller pode ser desabilitado em uma instância com `melicore.outbox.poller.enabled=false`; isso não desabilita o restante da aplicação.

Para voltar à versão antiga compatível com o esquema, primeiro interrompa todas as instâncias novas e só então inicie as antigas. Confirme a compatibilidade das migrações e acompanhe a outbox e a DLQ; não reverta ou apague dados apenas para silenciar alertas. Este procedimento operacional não é um mecanismo automático de fencing nem uma estratégia de implantação sem downtime.

## CI e releases

- `.github/workflows/ci.yml`: testes, gate de cobertura, regras de alerta, recuperação com contêineres isolados, relatórios e build da imagem Docker em pushes e PRs para `main`.
- `.github/workflows/release.yml`: uma tag `vX.Y.Z` dispara verificação, publicação da imagem no GHCR e criação de uma GitHub Release com o JAR. A release não constitui, por si só, um deploy.

## Limitações e segurança

- Há uma única conta local de demonstração, com HTTP Basic e CSRF; não há cadastro, papéis separados, TLS ou provedor de identidade. Os endpoints de health e Prometheus permanecem sem autenticação. Temporal UI, Grafana e demais serviços do Compose não são protegidos por essa conta. Mantenha todo o ambiente em rede controlada; não o exponha em produção.
- O estado de pagamento e a outbox são atômicos no PostgreSQL, mas Kafka e banco não compartilham transação: a entrega é **at-least-once**, não exactly-once. Falhas ou confirmações incertas podem gerar duplicatas, inclusive na DLQ. A projeção é eventualmente consistente e sua deduplicação não protege efeitos externos.
- O bloqueio do pedido serializa tentativas locais de pagamento e mantém uma transação aberta durante a chamada ao gateway simulado. Em uma integração real isso pode reduzir throughput e não impede cobrança duplicada após falha entre a resposta do provedor e o commit.
- Se um workflow falhar sem receber a confirmação de uma aprovação já gravada, o reconciliador realiza o estorno simulado e grava o evento na mesma transação. Tentativas tardias não iniciam pagamentos depois de o pedido ser marcado como `FAILED`. Não há consulta a provedor real: `REVIEW` exige investigação manual e não comprova se houve cobrança externa. Não existe interface para resolver esses casos automaticamente.
- O poller mantém bloqueios de até 25 eventos durante a publicação. Falhas em ambos os tópicos aguardam 30 segundos, sem jitter ou limite de tentativas; duplicatas continuam possíveis se o Kafka confirmar e a transação do banco falhar. Versões antigas do poller não usam esses bloqueios e não são coordenadas durante uma implantação mista.
- A migração marca como aprovados pedidos antigos com evento de aprovação na outbox; ela não reconstrói estornos simulados anteriores nem a projeção histórica. Eventos já removidos do Kafka pela retenção não serão automaticamente reprojetados.
- A publicação na DLQ marca o evento da outbox como processado; o diagnóstico e o replay são manuais. Não há gestão de permissões de operador, auditoria de replay ou política automatizada de retenção e tratamento da DLQ.
- A instrumentação é limitada aos pontos descritos na seção de tracing; não representa todos os componentes e chamadas internas do fluxo. Não há retenção durável, TLS ou controle de acesso no Jaeger local.
- A interface demonstra o fluxo: não há catálogo, cadastro individual de clientes ou integração real com serviços de pagamento, estoque e logística.

## Caminho para produção

Este projeto é didático e **não está pronto para produção**. Antes de uma implantação real, seria necessário, no mínimo:

1. Definir identidade e autorização por função, separação de operadores, TLS, isolamento de rede e gestão segura de segredos para todos os serviços.
2. Integrar provedores reais com chaves de idempotência, reconciliação de resultados incertos e compensações verificáveis; revisar o bloqueio e as transações em chamadas externas.
3. Projetar retenção, auditoria, monitoramento e procedimentos controlados de DLQ e replay; definir reconstrução da projeção e tratamento de eventos históricos.
4. Dimensionar retenção e recuperação do Temporal, incluindo o caso ambíguo de pedidos `PENDING`, e validar migrações e backfill em dados representativos.
5. Ampliar e proteger o tracing, definir amostragem e retenção, além de alertas, objetivos de serviço, testes de carga e de falhas, backups e recuperação testados.
6. Planejar implantação gradual, rollback, segurança da infraestrutura e revisão operacional independente.

## Solução de problemas

- **API não responde:** verifique `docker compose ps` e `docker compose logs --tail=50 checkout-engine`.
- **Dependências ainda inicializando:** inspecione os logs de PostgreSQL, Kafka e Temporal. Depois que estiverem prontos, reinicie os serviços que falharam com `docker compose restart <serviço>`.
- **Erro de migração do banco:** verifique os logs e a compatibilidade do schema. Os volumes contêm dados persistentes; faça backup antes de qualquer procedimento de limpeza.

## Uso de IA e autoria

O GitHub Copilot foi utilizado como assistente no desenvolvimento e na documentação. A aplicação não integra modelos de IA em tempo de execução; decisões e validações permanecem sob responsabilidade dos mantenedores.

Projeto educacional de [Jean Barbosa](https://github.com/JTBCode86).
