# Primeiro evento com PostgreSQL

Este MVP captura `INSERT`s (`onInsert`), `UPDATE`s (`onUpdate`) e `DELETE`s (`onDelete`) novos em uma tabela existente e entrega uma cópia dos campos declarados para cada grupo. A aplicação que escreve continua usando SQL. A instalação ocorre uma vez por tópico (você pode instalar tópicos distintos para `INSERT`, `UPDATE` e `DELETE` na mesma tabela). Você pode testar em papel único com `npm run pg:demo`, com quatro papéis não-superuser isolados (dono, produtor e dois consumidores) usando `npm run pg:isolation`, ou o fluxo completo de `UPDATE` e `DELETE` com `npm run pg:mutations`.

## Ver a migração sem banco

Com Node 24.7 ou superior, na pasta extraída, execute

```sh
npm run pg:preview
```

O comando exibe o SQL de instalação da fonte definida em examples/orders.mts. Não abre conexão. O SDK utiliza apenas o cliente pg que você fornecer. Não há pacote publicado.

## Testar a primeira falha

No host de teste, preserve as variáveis PGHOST, PGPORT, PGUSER, PGDATABASE e PGPASSWORD já usadas nos benchmarks. Se pg 8 ainda não estiver disponível na pasta, instale-o localmente.

```sh
npm install --no-save pg@8
npm run pg:demo
```

Somente a demonstração precisa da permissão CREATEDB. Ela usa o banco de entrada para conferir a conexão e solicitar uma base nova k2_demo_..., que fica preservada. As tabelas e triggers são criadas nessa base nova. A demonstração usa exclusivamente dados sintéticos. Não exige replicação lógica.

Confira as saídas JSON que a demonstração deve produzir.

1. database indica o nome exato da base nova.
2. rollback, captured e privateColumnExcluded conferem que a transação cancelada não gerou evento e a coluna secret ficou fora do histórico.
3. HANDLER_FAILED indica uma falha simulada logo depois de gravar o recibo. Um evento deve continuar pendente.
4. recovered indica que uma nova conexão recebeu o mesmo ID. O exemplo usa uma chave única no destino para manter um recibo após duas tentativas.
5. verified indica que a auditoria leu o histórico e recebeu uma segunda inserção. O financeiro alcançou esse evento de forma independente.

Se aparecer stopped, a execução falhou na etapa stage. Guarde o código e a etapa, sem enviar credenciais. A demonstração não remove o banco em caso de falha.

## Experimentar com dois terminais

No terminal do worker, mantenha as outras variáveis e troque PGDATABASE pelo nome retornado na primeira linha da demo.

```sh
export PGDATABASE=k2_demo_SUBSTITUA_PELO_NOME_GERADO
npm run pg:status
npm run pg:listen
```

No PowerShell a atribuição equivalente é `$env:PGDATABASE = 'k2_demo_...'`. O exemplo de listener e status aceita apenas nomes de bases do formato gerado pela demo.

No outro terminal, conecte um cliente SQL ao mesmo banco novo e insira um pedido com um ID ainda livre.

```sql
INSERT INTO public.orders (id, paid, secret)
VALUES (103, true, 'synthetic');
```

O primeiro terminal deve indicar um pedido pago no evento 3. Encerre com Ctrl+C, confirme o status e experimente inserir outro pedido com o listener desligado. Ao voltar ele deve retomar do último ACK. O grupo billing permanece independente de audit.

## Integrar em uma aplicação TypeScript

O exemplo abaixo pressupõe uma tabela public.orders com id integer NOT NULL e paid boolean NOT NULL. Os arquivos locais necessários são postgres.mts, pg-migration.mts, kit.mts e, para checagem estática, engine.d.mts. Use a configuração TypeScript do projeto para importações .mts e um cliente pg 8 conectado e dedicado. Tipos do pg podem ser instalados com @types/pg caso o projeto precise deles.

```ts
import { Client } from 'pg'
import { event, onInsert, postgres } from './postgres.mts'

const created = onInsert('orders', event('order.created', 'sales', {
  id: 'number',
  paid: 'boolean'
}))

const client = new Client({ connectionTimeoutMillis: 5000 })
client.on('error', () => console.error('Conexão PostgreSQL interrompida'))
await client.connect()
const app = postgres(client)
const stop = new AbortController()
process.once('SIGINT', () => stop.abort())

try {
  await app.apply(created)
  await app.listen(created, 'audit', async (order, eventId) => {
    if (order.paid) console.log('Pagamento registrado no evento', eventId)
  }, {signal: stop.signal})
} finally {
  await client.end()
}
```

Em uma aplicação com múltiplos processos, faça apply em uma etapa separada antes de ativar os workers. A instalação cria um schema por tópico, com o ponto literal no nome, seis tabelas (`meta`, `head`, `events`, `progress`, `consumers`, `resets`), uma view (`contract`) e uma função (`capture()`). Uma trigger de restrição na tabela de negócio captura cada nova linha. Uma segunda aplicação da mesma definição verifica a assinatura e a presença dos principais objetos. Mudanças de contrato exigem planejamento de migração. A prévia exportada por preview(created) permite inspecionar o DDL. Não há backfill, atualização automática ou remoção de objetos.

| Operação | Comportamento |
|---|---|
| app.consume(created, grupo, handler) | Tenta um evento. Retorna true após ACK, false se não havia trabalho ou se foi cancelada antes do processamento |
| app.listen(created, grupo, handler, opções) | Registra LISTEN, drena o histórico em lotes de até 100, aguarda avisos e confere o banco a cada 5 s em repouso. Aceita `reconnect` opcional (`{ connect, maxAttempts?, initialDelayMs?, maxDelayMs?, onReconnect? }`) para reconexão segura com backoff exponencial determinístico, fechamento do cliente quebrado, revalidação de contrato/acesso, reaquisição de advisory lock e novo `LISTEN` antes de reler pendências |
| app.status(created, grupo) | Retorna position, latest e pending em strings decimais. Um grupo novo começa na posição zero |
| app.retention(created, grupo?) | Retorna `{floor, latest, retained}` em strings decimais; quando `grupo` é informado, valida acesso e inclui `position` e `expired` (`0` quando em dia, ou quantos eventos à frente do cursor já foram expurgados) |
| app.prune(created, opções?) | Expurga eventos antigos em `events` e atualiza `head.floor` na mesma transação, retornando `{deleted, floor, latest, retained}`. Exige fonte física (`onInsert`, `onUpdate` ou `onDelete`) e aceita apenas `{keep?, before?, force?}` (`before` é inclusivo: `pos <= before`, alinhado ao `floor` retornado). No modo seguro (`force: false`), respeita o menor cursor entre `progress` e `consumers` (grupos autorizados sem `progress` valem `0`). No modo forçado (`force: true`), exige `keep` ou `before` explícitos e notifica listeners ociosos. Mantém lock `FOR UPDATE` em `head` durante o `DELETE` (use `before` para lotes menores em históricos grandes). Use `previewPrune` para inspecionar o SQL offline |
| app.resetToFloor(created, grupo) | Recupera explicitamente um grupo conhecido (`progress` ou autorizado em `consumers`) que esteja atrasado (`pos < head.floor`, inclusive sem linha em `progress` quando `head.floor > 0`), avançando o cursor para `head.floor` sob lock transacional (`GROUP_BUSY` se houver consumidor ativo) e gravando auditoria durável sem payload na tabela privada `resets` (`grp`, `from_pos`, `to_pos`, `skipped`, `reset_at`, `reset_by`). Grupos desconhecidos/typos ausentes de `progress` e `consumers` falham fechado com `UNKNOWN_GROUP` (`K2007`). Retorna `{group, fromPos, toPos, skipped, reset}`; idempotente quando `pos >= head.floor`. Exige fonte física (`onInsert`, `onUpdate` ou `onDelete`) e papel dono. Use `previewResetToFloor` para inspecionar o SQL offline |
| app.evolve(createdV2) | Evolui aditivamente um tópico já instalado (novas colunas `NOT NULL`), atualizando `capture()` e `meta` sem apagar histórico, cursores ou permissões; adquire lock `SHARE` na tabela de negócio para separar com segurança eventos v1 e v2. Exige fonte física (`onInsert`, `onUpdate` ou `onDelete`); após evoluir, use `createdV2` em futuros `grant`/`revoke`/`prune`/`resetToFloor`. Troca entre `insert`, `update` e `delete` falha com `BREAKING_CHANGE` (`K2005`). Use `previewEvolve` para inspecionar o SQL e `checkEvolution` para validar compatibilidade, unidades, amostras sintéticas, operação (`OPERATION_MISMATCH`) e ordem de deploy offline |
| app.grant(created, grupo, papel) / app.revoke(...) | Concede ou revoga acesso mínimo de consumo por tópico e grupo para um papel PostgreSQL existente. Exige fonte física (`onInsert`, `onUpdate` ou `onDelete`). Use `previewGrant` e `previewRevoke` para inspecionar o SQL offline |
| Opções | attempts de 1 a 10, padrão 3. delayMs de 0 a 60000, padrão 25. signal aceita AbortSignal. Em `listen`, `reconnect` opcional: `connect(signal)` (fábrica de cliente dedicado), `maxAttempts` (1..1000, padrão 5; `Infinity` somente com `AbortSignal`), `initialDelayMs` (0..60000, padrão 100), `maxDelayMs` (`initialDelayMs..300000`, padrão `Math.max(initialDelayMs, 5000)`), `onReconnect(info)` |

## Garantias e limites

- O produtor (`INSERT` em `public."<table>"`) não precisa de privilégios no schema `"k2_<topico>"`: a trigger `capture()` usa `SECURITY DEFINER` com `search_path = pg_catalog` e `REVOKE EXECUTE FROM PUBLIC`. Não execute `apply` com `SUPERUSER` em produção; use um papel dedicado dono da tabela e do schema.
- Consumidores autorizados via `grant(source, grupo, papel)` recebem apenas `USAGE` no schema do tópico, `SELECT` na view `contract` (sem o nome físico da tabela), `SELECT` em `head`, `events` e `consumers` (com RLS por papel) e `SELECT, INSERT, UPDATE` em `progress` (com RLS por grupo e papel). Não recebem acesso a tabelas de negócio, a `meta`, a `resets` nem a `DELETE` em `progress`. `pg_try_advisory_lock` e `LISTEN/NOTIFY` não possuem ACL por papel no PostgreSQL.
- Suporte inicial a tabelas permanentes comuns de public. Campos planos NOT NULL, de 1 a 50. `number` aceita `smallint` e `integer`; `bigint` aceita `bigint` (`pg_catalog.int8`); `numeric` aceita `numeric` e `decimal` (`pg_catalog.numeric`, com ou sem `(p,s)`); `string` aceita `text` e `varchar`; `boolean` aceita `boolean`. Campos `bigint` e `numeric` são projetados via `(NEW."col")::pg_catalog.text` em `capture()` e entregues como `string` decimal canônica (inferida como `string` em TypeScript), preservando inteiros acima de `2^53 - 1` (`-9223372036854775808`..`9223372036854775807`) e escala decimal com zeros finais. Em `numeric`, a trigger `capture()` bloqueia `'NaN'`, `'Infinity'` e `'-Infinity'` com `22P02` (`INVALID_NUMERIC`) antes de avançar `head.pos` (em `numeric(p,s)` restrito o próprio typmod do PostgreSQL já recusa `±Infinity` com `22003`). Fontes sem `bigint`/`numeric` mantêm SQL idêntico byte a byte. Em runtime, `consume`/`listen`/`contract.check` validam com leitura única (snapshot plano) e falham fechado com `INVALID_PAYLOAD` antes do ACK para overflow de `int8`, `'-0'`/`'-0.00'`, zeros à esquerda, notação científica, `NaN`/`Infinity` e JS `number`/`bigint`. Identificadores minúsculos iniciados por letra, com dígitos ou sublinhado. Tópicos de até 48 caracteres aceitam segmentos separados por ponto. Use nomes públicos para tópico, proprietário e grupo.
- A posição é decimal, única apenas dentro do tópico na mesma instalação. Use tópico e posição como chave de deduplicação. Entrega pelo menos uma vez. Se o processo cair antes do ACK, eventos já processados podem voltar. Efeitos externos precisam de idempotência própria.
- O listener processa em ordem e confirma o prefixo concluído. Se o handler esgotar as tentativas, ele rejeita com HANDLER_FAILED, eventId e attempts. O evento com falha permanece pendente. Corrija a causa e reinicie o listener. Cancelar deixa a tentativa em andamento terminar. O SDK não interrompe código de negócio travado.
- Use uma conexão dedicada, ociosa e fora de transação por listener, sem pool em modo de transação. Não execute SQL do handler nessa conexão. Para consultar status em paralelo use outra conexão. Só um worker por tópico e grupo. A trava é de sessão. Ao perder a sessão pode haver sobreposição temporária de efeitos. Sem `options.reconnect`, `listen()` mantém o comportamento legado (encerra com `SESSION_LOST`/`ACK_UNKNOWN` sem fechar o cliente nem tentar reconectar). Com `options.reconnect`, `listen()` fecha o cliente quebrado (com listener `error` durante `end()`), aplica backoff exponencial determinístico até `maxDelayMs`, abre nova conexão dedicada via `connect(signal)`, reexecuta `meta -> access -> lock -> listen -> register -> status -> read` e drena em ordem eventos gravados durante a queda. `GROUP_BUSY` transitório só é tolerado após queda anterior (`hasDropped`); o contador de tentativas só reseta após sessão saudável (`ACK` confirmado ou dreno ocioso). Erros não recuperáveis (`CONTRACT_MISMATCH`, `PERMISSION_DENIED`, `RETENTION_GAP`, `INVALID_PAYLOAD`, `HANDLER_FAILED`, `NOT_INSTALLED`, `CURSOR_GAP`, `CURSOR_CONFLICT`, `INVALID_POSITION`, `ACK_UNKNOWN` sem queda, `INVALID_CLIENT`, `CLIENT_BUSY`, `GROUP_BUSY` inicial) falham fechado imediatamente sem mascaramento no `finally`. Em `consume`/`status`/`retention`, códigos transitórios de conexão (`08000`..`08P01`, `57P01`..`57P03`, erros de socket) invalidam o cliente e mapeiam para `SESSION_LOST` quando `fallback === 'STORAGE_ERROR'`. Limite conhecido: `query_timeout` no `pg` 8 rejeita sem `.code` e portanto falha fechado sem retry automático.
- **Captura de `UPDATE` e `DELETE` (PG 9)**: use `onUpdate('orders', contrato)` (`AFTER UPDATE`, `tgtype=17`, projeção e guarda `INVALID_NUMERIC` sobre `NEW`) e `onDelete('orders', contrato)` (`AFTER DELETE`, `tgtype=9`, projeção e guarda `INVALID_NUMERIC` sobre `OLD`), coexistindo na mesma tabela com `onInsert` em tópicos distintos. Fontes `onInsert` preservam assinatura formato `1` e SQL byte a byte idêntico; `onUpdate`/`onDelete` usam assinatura formato `2` (`[2, tabela, tópico, owner, campos, operação]`), projetada automaticamente na view `contract` sem expor a tabela física. Não há `UPDATE OF`: `UPDATE` ou `DELETE` sem efeito (0 linhas ou `ROLLBACK`) gera 0 eventos, mas um `UPDATE` que toque coluna fora da projeção ou reescreva o mesmo valor ainda emite evento com a projeção declarada. `TRUNCATE` não dispara `AFTER DELETE`, e `INSERT ... ON CONFLICT DO UPDATE` dispara `AFTER UPDATE` no ramo de conflito. Em `numeric` sem restrição, um `DELETE` ou `UPDATE` sobre linha pré-existente com `'NaN'`, `'Infinity'` ou `'-Infinity'` falha fechado com `22P02` (`INVALID_NUMERIC`) antes de avançar `head.pos`.
- O expurgo do histórico é explícito via `app.prune(source, options?)` e a recuperação de cursor após `RETENTION_GAP` é explícita via `app.resetToFloor(source, grupo)` — não há limpeza ou salto automático em segundo plano. `resetToFloor` exige que o grupo já exista em `progress` (ex.: após primeira tentativa de `consume`/`listen` em papel único) ou esteja autorizado em `consumers` (via `grant`); grupos desconhecidos/typos falham fechado com `UNKNOWN_GROUP` (`K2007`) sem criar linha fantasma nem travar o `prune` seguro (a checagem em `consumers` usa `ACCESS SHARE` para evitar contenção com `grant`/`revoke`). Instalações anteriores ao PG 6 (sem a tabela `resets`) falham fechado com `CONTRACT_MISMATCH` (`K2003`) nas operações administrativas (`apply`, `grant`, `revoke`, `evolve`, `prune`, `resetToFloor`) após checagem de dono (`PERMISSION_DENIED` / `42501`); instalações anteriores ao PG 5 (sem `head.floor`) também falham com `STORAGE_ERROR` em `consume`/`listen`/`retention` até migração/reinstalação. Não há partições, CDC via WAL, grupos com múltiplos workers ativos ou suporte a operações em massa. A trigger é diferida por linha e pode encarecer commits concorrentes. SET CONSTRAINTS pode adiantar a execução. Uma falha na captura desfaz a transação produtora.

| Código | Ação |
|---|---|
| INVALID_TABLE ou INVALID_COLUMNS | Conferir nome, tipos (`smallint`/`integer` para `number`, `bigint`/`int8` para `bigint`, `numeric`/`decimal` para `numeric`, `text`/`varchar` para `string`, `boolean` para `boolean`) e NOT NULL antes de aplicar |
| INVALID_NUMERIC (`22P02`) | A trigger `capture()` recusou `'NaN'`, `'Infinity'` ou `'-Infinity'` em coluna `numeric` e desfez a transação antes de avançar `head.pos` (em `numeric(p,s)` restrito o próprio typmod do PostgreSQL recusa `±Infinity` com `22003`) |
| INVALID_ROLE | Conferir identificador do papel (minúsculo, não reservado) e se existe em `pg_roles` |
| INVALID_PRUNE | Conferir `{keep?, before?, force?}` (sem chaves extras; `keep`/`before` inteiros não negativos até `int8` max, `before` inclusivo; `force: true` exige `keep` ou `before`) |
| BREAKING_CHANGE | Evolução incompatível recusada (`evolve`): remoção de campo, troca de tipo, `owner`, tabela ou operação (`insert`/`update`/`delete`) exigem novo tópico. Em `checkEvolution`, trocas cruzadas entre operações reportam `OPERATION_MISMATCH` |
| RETENTION_GAP | O cursor do grupo ficou atrás do piso retido (`head.floor`) — após expurgo forçado ou ao adicionar um grupo novo (posição `0`) em tópico com `head.floor > 0`; consultar `retention(contrato, grupo)` e, se apropriado, avançar explicitamente como dono via `resetToFloor(source, grupo)` |
| PERMISSION_DENIED | Conferir se o papel recebeu `grant` para o tópico e grupo corretos (ou se foi revogado). Operações administrativas (`apply` em tópico existente, `grant`, `revoke`, `evolve`, `prune`, `resetToFloor`) exigem o papel dono do schema |
| CONTRACT_MISMATCH | Conferir assinatura e objetos existentes. Não sobrescrever o schema |
| CLIENT_BUSY ou GROUP_BUSY | Usar outra conexão para outra operação ou encerrar o worker anterior do grupo (incluindo antes de `resetToFloor`). Em `listen` com `reconnect`, `GROUP_BUSY` na sessão inicial falha fechado; após queda anterior é retentado até `maxAttempts` |
| INVALID_RECONNECT, INVALID_CLIENT ou RECONNECT_EXHAUSTED | Conferir opções de `reconnect` (sem chaves extras; `maxAttempts` `1..1000` ou `Infinity` apenas com `AbortSignal`; `maxDelayMs >= initialDelayMs`), validar que `connect(signal)` devolve cliente dedicado novo/não invalidado e inspecionar `{topic, group, attempts, lastCode}` no esgotamento (sem mensagens originais nem credenciais) |
| SESSION_LOST, ACK_UNKNOWN, INSTALL_UNKNOWN, EVOLVE_UNKNOWN, PRUNE_UNKNOWN, RESET_UNKNOWN, GRANT_UNKNOWN ou REVOKE_UNKNOWN | Encerrar a conexão e conferir estado com nova sessão. A operação pode ter sido efetivada |
| RESET_FAILED | Falha ao executar `resetToFloor` ou validar seu resumo; a transação foi revertida |
| UNKNOWN_GROUP | Grupo informado em `resetToFloor` não existe em `progress` nem está autorizado em `consumers` (proteção contra erro de digitação e linha fantasma travando `prune` seguro) |
| CURSOR_CONFLICT, CURSOR_GAP ou INVALID_PAYLOAD | Parar o grupo e investigar histórico, permissões e contrato (em evoluções, eventos legados anteriores a `evolve` não contêm campos novos). Não pular registros |

Em desenvolvimento, execute `node --test test/postgres.test.mjs test/pg-migration.test.mjs test/pg-isolation.test.mjs test/pg-isolation-regressions.test.mjs test/pg-evolution.test.mjs test/pg-evolution-regressions.test.mjs test/pg-retention.test.mjs test/pg-retention-regressions.test.mjs test/pg-reset.test.mjs test/pg-reset-regressions.test.mjs test/pg-reconnect.test.mjs test/pg-reconnect-regressions.test.mjs test/pg-types.test.mjs test/pg-types-regressions.test.mjs test/pg-mutations.test.mjs test/pg-mutations-regressions.test.mjs` para os testes locais. Os roteiros `npm run pg:demo`, `npm run pg:isolation`, `npm run pg:evolve`, `npm run pg:retention`, `npm run pg:reset`, `npm run pg:reconnect`, `npm run pg:types` e `npm run pg:mutations` validam o comportamento com PostgreSQL real.
