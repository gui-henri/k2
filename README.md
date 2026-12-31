# Kafka 2 · laboratório de eventos

**O primeiro evento deve ser fácil. A primeira falha também.** Este protótipo testa um kit embutido com contratos TypeScript, histórico local e progresso independente por consumidor. Nome provisório, sem compatibilidade com o protocolo Kafka.

## Contratos entre equipes

Execute `npm run teams` para testar Vendas e Estoque com o mesmo pacote tipado, sem conectar ao banco. O [guia de equipes](docs/equipes.md) explica como compartilhar a definição sem expor a tabela na API, isolar permissões com `grant`/`revoke` (`npm run pg:isolation`) e evoluir contratos aditivamente com `checkEvolution` e `evolve` (`npm run pg:evolve`).

## Primeiro evento com PostgreSQL

Use `npm run pg:preview` para inspecionar a migração offline. O [guia do SDK PostgreSQL](docs/postgres.md) mostra a instalação, o listener tipado, a recuperação após falha com `npm run pg:demo`, o isolamento por papel, tópico e grupo com `npm run pg:isolation`, a evolução compatível de contratos com `npm run pg:evolve`, a retenção/expurgo seguro com `npm run pg:retention`, a recuperação explícita de cursor após `RETENTION_GAP` com `npm run pg:reset`, a reconexão segura de listeners com backoff e reaquisição de lock com `npm run pg:reconnect`, os tipos `bigint` e `numeric` sem perda de precisão com `npm run pg:types` e a captura de `UPDATE` e `DELETE` com `npm run pg:mutations`.

## Experimentos de desempenho

O foco é gerar eventos com triggers, histórico compartilhado e um cursor durável por grupo. Adiamos CDC via WAL. O broker Go e o SDK SQLite continuam disponíveis como protótipos separados. A integração com PostgreSQL está em fase de testes.

O [teste de commits simultâneos](docs/commit.md) separa o custo do INSERT e do COMMIT com até oito escritores e lotes de até 100 linhas por sessão. O [teste de transações longas](docs/hold.md) compara um segundo pedido independente enquanto o primeiro mantém a transação aberta. O [teste de cursores](docs/cursores.md) cobre leitura e confirmação por grupo.

## Broker experimental em Go

Com Go 1.23 ou posterior, rode `go run ./cmd/k2demo`. O cliente publica bytes por TCP, encerra o processo do servidor depois da confirmação, reinicia com o mesmo log e compara os bytes no offset 1. Procure `RECOVERED`, `sameBytes: true` e `next: EMPTY`. O [guia do broker](docs/broker.md) inclui comandos para dois terminais, uma medição de disco e o contrato Protobuf. A primeira compilação precisa do módulo Protobuf em cache ou de acesso ao proxy do Go.

Para publicar 100 eventos por TCP em um lote e conferir cada posição após reiniciar o servidor, rode `go run ./cmd/k2demo -batch`. O [guia do cliente Go](docs/broker.md) mostra como usar `PublishBatch` e limitar requisições simultâneas na mesma conexão. O [ensaio de desempenho](docs/desempenho.md) mede o custo de formar os lotes.

O cliente Go busca por posição explícita. A SDK TypeScript abaixo continua ligada ao SQLite, onde há transações com o pedido e progresso por grupo.

## Primeira aplicação com a SDK

Com Node 24.7, execute `node scripts/events.mjs demo` na raiz, sem instalação. A loja salva pedido e evento na mesma transação SQLite. O financeiro grava o recibo e perde a resposta três vezes. Compare `before` e `after`. O evento 1 passa de pendente para confirmado e o total de recibos permanece em um. Para repetir em processos separados, siga os cinco comandos do [piloto](docs/piloto.md).

O [exemplo completo](examples/shop.mjs) cria as tabelas de negócio. A SDK inicializa o histórico e os cursores. Com a tabela `orders` já criada e uma base de teste, o trecho abaixo publica e lê um evento.

```ts
import { event, openEvents } from './sdk.mts';

const loja = openEvents('piloto.sqlite');
const pago = event('pedido.pago', 'pagamentos', { pedido: 'string', centavos: 'number' });
try {
  const pedido = { pedido: 'p2', centavos: 4200 };
  loja.transaction(tx => {
    tx.insert('orders', pedido);
    tx.emit(pago, pedido);
  });
  await loja.consume(pago, 'auditoria', async (dados, id) => {
    console.log(id, dados.centavos);
  });
} finally {
  loja.close();
}
```

Use um pedido novo por execução. Cada chamada de consumo tenta um evento, por padrão até três vezes com intervalo de 25 ms. O diagnóstico `node scripts/events.mjs doctor piloto.sqlite --json` lista apenas grupos que já tentaram consumir. Use nomes públicos de grupo e tópico. O comando abre a base em modo somente leitura e omite os valores do pedido.

## Recuperar um pagamento antigo

Execute `node scripts/recovery.mjs demo`. O financeiro exige `centavos` mas o evento 1 ainda usa `valorCentavos`. O [leitor de exemplo](examples/recovery.mjs) adapta os dois formatos em uma cópia temporária. Confira no JSON as tentativas `[1,1,2]`, os efeitos `[1,2]` e `sourceUnchanged: true`. O [roteiro B](docs/piloto.md) explica o bloqueio, a resposta perdida e a verificação da origem. A CLI aceita apenas o cenário sintético.

## Preparar um piloto local

Rode `node scripts/pilot.mjs prepare rodada-01` com um nome de pasta novo. A inclui uma área de trabalho vazia e a SDK, B reproduz um bloqueio de leitura e C traz três propostas de mudança entre equipes. Entregue uma pasta por vez. Reserve `observer.json` e o [roteiro](docs/piloto.md) para o observador. Antes da recuperação, `node scripts/pilot.mjs verify rodada-01` retorna `PENDING` com saída 1. Após a correção, `VERIFIED` confirma o estado de B e a integridade dos JSONs de C. A e as justificativas de C exigem avaliação humana.

## Experimentos anteriores

Rode `node scripts/delivery.mjs` para comparar envio HTTP direto, outbox, log separado e histórico transacional. O [guia de entrega](docs/entrega.md) explica os 32 resultados e mostra por que salvar o pedido e publicar o evento em transações separadas pode deixar uma venda sem entrega. O experimento usa somente HTTP local e bancos temporários.

Para conferir se uma mudança em pagamentos quebra o financeiro, execute `node scripts/contracts.mjs demo`. O [guia de contratos](docs/contracts.md) explica como comparar versões ativas, validar o valor de um pedido sintético e gerar tipos TypeScript para dois serviços. O exemplo roda em Node 24.7 sem instalação.

Para reproduzir uma cobrança duplicada e testar a correção com o mesmo pedido sintético, rode `node scripts/replay.mjs demo`. O controle registra dois efeitos e o destino idempotente registra um. Ambos recebem duas tentativas. O [guia de replay](docs/replay.md) mostra como extrair o primeiro evento pendente de um banco de laboratório em modo somente leitura e convertê-lo em teste de regressão.

Com Node 24.7.0, na raiz extraída, sem instalação ou Docker, execute

```sh
node demo.mjs
node --test "test/*.test.mjs"
node scripts/impact.mjs examples/break.json
```

A demo em memória publica um pedido. Estoque termina, entrega falha e tenta novamente. Procure HANDLER_FAILED, RETRY e DONE. O diagnóstico é montado no exemplo. Ainda não existe coletor automático. O último comando retorna **1 de propósito**. O time de pagamentos quer trocar centavos de número para texto. O histórico deixa de atender ao novo contrato e financeiro precisa do número. Estoque só usa pedido. Saída 0 significa compatível nas regras atuais, 2 indica entrada inválida.

## API Log em memória ou arquivo

```ts
import { Log } from './engine.mjs';
import { event } from './kit.mts';

const log = new Log('loja.sqlite');
try {
  const pago = event('pedido.pago.v1', 'pagamentos', { pedido: 'string', centavos: 'number' });
  pago.emit(log, { pedido: 'A', centavos: 4200 });
  pago.next(log, 'estoque', ({ pedido }) => { console.log(pedido); });
  console.log(pago.status(log, 'estoque'));
} finally {
  log.close();
}
```

O contrato infere tipos e valida em execução. Node remove a sintaxe de tipos ao executar. A checagem estática é separada. O motor de baixo nível aceita JSON e pode contornar o contrato. O detector inicial `scripts/impact.mjs` compara campos planos. O verificador `scripts/contracts.mjs` também compara unidades, exemplos e todas as combinações de versões declaradas. Ambos dependem das informações fornecidas pelas equipes.

## Modelo mental da API Log

- Um evento é uma linha imutável pela API. Uma sequência de IDs globais mais um índice ordenado por tópico e ID permite achar o próximo registro. IDs podem pular dentro de um tópico.
- Cada par de tópico e grupo guarda um marcador, o cursor. Grupos novos leem desde o início. O mesmo grupo retoma do cursor salvo. Uma chamada a next tenta um evento e devolve false quando não há trabalho.
- O motor adquire a transação de escrita antes de ler, executa o handler e salva o cursor em caso de sucesso. Uma falha mantém o registro na frente da fila daquele grupo. A aplicação precisa tentar outra vez. Não há descarte ou reprocessamento automático.

| Cenário | Garantia ou limite |
| --- | --- |
| Processo cai antes do commit | Reentrega ao tentar de novo com o mesmo arquivo e grupo |
| Efeito externo ocorreu antes da queda | Pode repetir. Use chave idempotente estável no destino. ID local sozinho não identifica bancos distintos |
| Replay de pedido sintético | Exporta apenas o primeiro evento pendente do grupo financeiro se corresponder ao exemplo. O replay usa outra base em memória e preserva o cursor de origem |
| Falha simulada entre cobrança e confirmação | Duas tentativas geram dois efeitos no controle e um no destino simulado com deduplicação. A simulação não garante idempotência em produção |
| Destino ou formato desconhecido | O replay recusa a entrada. Só executa a simulação interna, sem carregar código de usuário |
| Contratos de equipes | Compara todas as versões ativas declaradas de produtores e consumidores. Uma equipe fora do inventário ou sem projeção gera alerta se aparecer em uma dessas fontes |
| Unidade monetária | Identifica unidades distintas e divergências no mesmo exemplo sintético. Não detecta mudanças de comportamento que não apareçam nos contratos nem nas amostras |
| Dois consumidores | Cursores independentes por grupo, um escritor por arquivo. Handler lento bloqueia outros escritores |
| Handler assíncrono no motor Log | Não suportado. Retornar Promise falha e não cancela trabalho já iniciado |
| Transação do SDK C4 | `tx.insert` e `tx.emit` no mesmo SQLite confirmam juntos. Um erro dessas operações desfaz o conjunto mesmo se o callback capturar a exceção. O callback deve ser síncrono |
| Consumo no SDK C4 | `consume` aguarda o handler assíncrono antes de confirmar. Cada tentativa recebe o mesmo ID e uma cópia dos campos declarados pelo leitor. Contrato incompatível mantém o evento pendente |
| Consumo simultâneo no SDK C4 | A mesma instância recusa uma segunda chamada ativa para o mesmo tópico e grupo. Entre processos ou instâncias, cabe à aplicação garantir um consumidor por grupo e tópico |
| Contrato legado C4B | O leitor do exemplo reconhece dois formatos e rejeita a presença simultânea dos dois campos. Uma falha no segundo evento permite retomar desse ponto. A SDK não migra contratos automaticamente |
| Recibo da loja C4 | Uma falha após gravar o recibo mantém o evento pendente. O ID único no banco da loja evita outro recibo na retomada. Uma cobrança externa precisaria de deduplicação própria |
| Falha entre o pedido e a publicação no laboratório | Envio direto e log em outro arquivo podem deixar um pedido sem evento. Outbox e journal no mesmo SQLite desfazem as duas gravações se a transação não for confirmada |
| Capacidade esgotada | Com um produtor sequencial, outbox, log e journal recusam o pedido antes da gravação ao atingir o limite de pendências de financeiro. O envio direto não mantém fila |
| Histórico no journal | Cada grupo retoma do próprio cursor após reinício. Uma auditoria iniciada depois da confirmação pelo financeiro ainda lê o histórico completo. O atraso da auditoria não limita a publicação |
| Worker HTTP local perde a resposta depois de registrar o efeito | Reenviar pode cobrar duas vezes. O destino de teste com deduplicação persiste o ID do pedido e o efeito no mesmo SQLite e reconhece a repetição após reiniciar |
| Piloto C4C | A verificação compara a origem e os nove JSONs com hashes guardados pelo observador e lê a cópia sem executar o código do participante. Não autentica a autoria nem isola código hostil |
| Histórico grande | Sem expiração, limite de disco ou controle de pressão. Contar pendentes percorre registros |
| Log Go | Um escritor cooperativo por arquivo, CRC32C e Sync antes de confirmar. Reinício percorre todo o histórico. Uma cauda parcial reconhecível é truncada. Corrupção detectada em registro completo impede abrir o log |
| Lotes C6.2 | Até 1.000 eventos e 1 MiB de payload por grupo. Falha de validação não grava. Chamadas concorrentes podem dividir um Sync. Falha de escrita ou sincronização deixa o resultado incerto e pode preservar um prefixo do lote |
| TCP C6 | CLI em loopback com um fluxo por arquivo. Publicação sem resposta pode ter sido gravada. Request ID não deduplica. Buscar novamente o mesmo offset relê o evento |
| Lotes TCP C6.3 | Uma resposta válida confirma o primeiro offset e a quantidade. O cliente limita a janela de 1 a 16 requisições e exige respostas na ordem de envio. Sem retry automático. Chamadas aguardando admissão ainda ocupam memória no produtor |
| Múltiplas máquinas | Sem autenticação, consenso ou replicação. Não compartilhe arquivos por rede nem exponha o servidor |
| Isolamento PostgreSQL (PG 3) | Papéis consumidores só leem `contract`, `head`, `events` e o próprio grupo em `progress`/`consumers` (via RLS), sem acesso às tabelas de negócio nem a `meta`. A trigger `capture()` usa `SECURITY DEFINER` com `search_path = pg_catalog`, permitindo produtor sem acesso ao schema `k2_*`. Não use superuser como dono em produção. `pg_try_advisory_lock` e `LISTEN/NOTIFY` não têm ACL por papel no PostgreSQL |
| Evolução de contratos PostgreSQL (PG 4) | `evolve(sourceV2)` aceita apenas adições compatíveis de colunas `NOT NULL`, preservando histórico, cursores e permissões; remoção de campo, troca de tipo, `owner` ou tabela falham com `BREAKING_CHANGE` (`K2005`). Consumidores v1 recebem projeção estrita dos campos que declararam; campos fora do contrato do produtor geram `INVALID_PAYLOAD`. Consumidores v2 falham fechado (`INVALID_PAYLOAD`) em eventos antigos anteriores à evolução. `checkEvolution` detecta quebras estruturais, troca de unidade (`UNIT_MISMATCH`), mudança silenciosa de valor sintético (`EXAMPLE_MISMATCH`) e ordem de deploy (`DEPLOY_ORDER`) sem expor valores das amostras |
| Retenção e expurgo PostgreSQL (PG 5) | `head.floor` registra o piso durável de expurgo (`0 <= floor <= pos`). No modo seguro (`prune(source, {keep?, before?})`), remove apenas eventos já confirmados por todos os grupos em `progress` e `consumers` (grupos autorizados sem `progress` contam como posição `0`; sem grupos, nada é apagado). No modo forçado (`force: true`, exigindo `keep` ou `before`), avança `head.floor` e apaga na mesma transação; consumidores atrasados recebem `expired > '0'` em `retention()` e falham fechado com `RETENTION_GAP` em `consume`/`listen` mesmo com `events` vazia. Sem expurgo automático em segundo plano |
| Recuperação explícita de cursor PostgreSQL (PG 6) | `resetToFloor(source, group)` (exclusivo do dono; prévia offline em `previewResetToFloor`) avança o cursor de um grupo conhecido (presente em `progress` ou autorizado em `consumers`) que ficou atrasado (`pos < head.floor`, inclusive sem linha em `progress` quando `head.floor > 0`) exatamente para `head.floor` sob `meta SHARE`, `pg_try_advisory_xact_lock` (mesma chave `[topic, group]` dos consumidores -> `GROUP_BUSY`), `head FOR SHARE` e `progress FOR UPDATE`, gravando trilha durável sem payload na tabela privada `resets` (`grp`, `from_pos`, `to_pos`, `skipped`, `reset_at`, `reset_by`). Grupos desconhecidos/typos ausentes de `progress` e `consumers` falham fechado com `UNKNOWN_GROUP` (`K2007`) sem criar linha fantasma nem auditoria falsa. Idempotente quando `pos >= head.floor` (sem retrocesso nem salto falso). Sem salto automático antes do reset explícito. Papéis não-dono recebem `PERMISSION_DENIED` (`42501`) nas operações administrativas (`apply` existente, `grant`, `revoke`, `evolve`, `prune`, `resetToFloor`) |
| Reconexão de listener PostgreSQL (PG 7) | Opt-in via `options.reconnect` em `app.listen` (`{ connect, maxAttempts?, initialDelayMs?, maxDelayMs?, onReconnect? }`); sem `reconnect`, o comportamento legado permanece idêntico. Após queda em repouso ou falha transitória (`08000`..`08P01`, `57P01`..`57P03`, erros de socket), fecha o cliente antigo (com listener `error` durante `end()`), aplica backoff exponencial determinístico até `maxDelayMs` e reexecuta `meta -> access -> lock -> listen -> register -> status -> read` antes de drenar pendências gravadas na janela de queda. `GROUP_BUSY` só é tolerado após queda anterior (`hasDropped`). Queda antes/durante `ACK` reentrega o mesmo `pos` se não commitou ou retoma em `pos + 1` se commitou. Erros não recuperáveis (`CONTRACT_MISMATCH`, `PERMISSION_DENIED`, `RETENTION_GAP`, `INVALID_PAYLOAD`, `HANDLER_FAILED`, `NOT_INSTALLED`, `CURSOR_GAP`, `CURSOR_CONFLICT`, `INVALID_POSITION`, `ACK_UNKNOWN` sem queda, `INVALID_CLIENT`, `CLIENT_BUSY`, `GROUP_BUSY` inicial) falham fechado imediatamente sem mascaramento no `finally`. Contador de tentativas só reseta após sessão saudável (`ACK` confirmado ou dreno ocioso), evitando loop infinito em servidor flapping (`RECONNECT_EXHAUSTED` sem vazar credenciais). `maxAttempts: Infinity` exige `AbortSignal`. Códigos transitórios também passam a invalidar o cliente e reportar `SESSION_LOST` em `consume`/`status`/`retention` quando `fallback === 'STORAGE_ERROR'`. `query_timeout` do `pg` 8 sem `.code` falha fechado sem retry automático |
| Tipos `bigint` e `numeric` PostgreSQL (PG 8) | Campos `'bigint'` (`pg_catalog.int8`) e `'numeric'` (`pg_catalog.numeric`/`decimal`, com ou sem `(p,s)`) `NOT NULL` usam representação canônica em `string` decimal (inferida como `string` em TypeScript), projetada via `(NEW."col")::pg_catalog.text` no `jsonb` de `capture()` para preservar inteiros acima de `2^53 - 1` (`-9223372036854775808`..`9223372036854775807`) e escala decimal com zeros finais. Guarda `22P02` (`INVALID_NUMERIC`) em `capture()` rejeita `'NaN'`, `'Infinity'` e `'-Infinity'` antes de avançar `head.pos` (em `numeric(p,s)` restrito o próprio typmod do PostgreSQL já recusa `±Infinity` com `22003`). Fontes legadas (`number`/`string`/`boolean`) mantêm SQL idêntico byte a byte. Validação local em runtime falha fechado com `INVALID_PAYLOAD` antes do ACK (rejeitando overflow de `int8`, `'-0'`/`'-0.00'`, zeros à esquerda, notação científica, `NaN`/`Infinity` e JS `number`/`bigint`) sem vazar valores. `projectPayload`, `event().check` e `checkEvolution` fazem snapshot plano com leitura única de propriedades (proteção contra TOCTOU e vazamento de erro de getters). `evolve`/`checkEvolution` bloqueiam qualquer troca entre `number` ↔ `bigint` ↔ `numeric` ↔ `string` ↔ `boolean` (`BREAKING_CHANGE` / `K2005` e `TYPE_MISMATCH`) e detectam mudanças de precisão/escala em amostras (`EXAMPLE_MISMATCH`). O pacote público `@demo/sales-events` exporta `OrderSettled` sem depender do runtime do SDK |
| Captura de `UPDATE` e `DELETE` PostgreSQL (PG 9) | `onUpdate(tabela, contrato)` e `onDelete(tabela, contrato)` declaram fontes tipadas coexistentes na mesma tabela em tópicos distintos com `onInsert`, usando triggers diferidas por linha `AFTER UPDATE` (`tgtype=17`, projeção e guarda `INVALID_NUMERIC` em `NEW`) e `AFTER DELETE` (`tgtype=9`, projeção e guarda `INVALID_NUMERIC` em `OLD`). `insert` (ou `operation` omitida em `pg-migration.mts`) preserva assinatura formato 1 e SQL idêntico byte a byte; `update` e `delete` usam assinatura formato 2 (`[2, tabela, tópico, owner, campos, operação]`), alinhada à view `contract` (`signature::jsonb - 1`). Sem `UPDATE OF`: `UPDATE` de 0 linhas ou sob `ROLLBACK` gera 0 eventos, mas `UPDATE` que toque coluna fora da projeção ou reescreva o mesmo valor emite evento com a projeção declarada (sem expor colunas fora do contrato). `TRUNCATE` não dispara `AFTER DELETE`, e `INSERT ... ON CONFLICT DO UPDATE` dispara `AFTER UPDATE` no ramo de conflito. `confirmSource`, `evolve` (`BREAKING_CHANGE` / `K2005` via `current_sig->0`/`->5`) e `checkEvolution` (`OPERATION_MISMATCH`) bloqueiam trocas entre `insert`, `update` e `delete`; objetos forjados com `operation` (inclusive herdada, não-enumerável ou via `Proxy`) falham com `INVALID_SOURCE`. Isolamento/RLS, `grant`/`revoke`, `prune`/`retention`/`RETENTION_GAP` e `resetToFloor` funcionam de forma uniforme |

SQLite via node:sqlite é experimental na versão testada. O laboratório C3 usa um destino HTTP local com registro persistente de efeitos. O histórico transacional é experimental e separado da API Log. Não há um provedor serverless, coordenação entre máquinas ou garantia de entrega exatamente uma vez.

## Verificação

A [comparação C6.4](docs/comparacao.md) registra K2 direto, K2 TCP e SQLite WAL/FULL com a mesma carga. Reproduza com `node scripts/compare.mjs 3 3`. JetStream ficou pendente por ausência do binário e falha de DNS ao obter a versão oficial.

Use Node 24.7 e Go 1.23 ou posterior. O check inclui `go vet`, testes, exemplo, demonstrações TCP com reinício e 15 mutações dirigidas em Go além das verificações Node.

```sh
npm install --no-save --ignore-scripts typescript@5.9.2
node scripts/check.mjs
```

Também aceita TYPESCRIPT_PATH apontando para o pacote local do compilador. O check verifica tipos positivos e negativos do SDK e dos contratos gerados, lint de AST para construções selecionadas, demo, saída da CLI, testes unitários e de integração e 166 mutações dirigidas em JS/TS (além de 15 em Go) em cópias temporárias. Não mede cobertura geral de mutação. O motor JS tem declaração manual. A validação de tipos ainda não comprova correspondência completa com a implementação. A CI segue em .github/workflows/check.yml.

## Como conduzir

Leia AGENTS.md para papéis e autonomia, PLANO.md para próximos ciclos, docs/pesquisa.md para dores e fontes e docs/alternativas.md para comparação e piloto. A hipótese de distribuição é preservar a API com um transporte substituível. Um adaptador remoto exigirá API assíncrona e testes de conformidade antes de qualquer promessa de paridade.
