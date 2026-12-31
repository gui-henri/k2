# Eventos entre equipes

A equipe de Vendas mantém a captura. A de Estoque importa um contrato com tópico, responsável e campos. O nome físico da tabela fica no código de Vendas. O cliente de Estoque ainda precisa acessar o PostgreSQL do produtor.

## Exercício sem banco

Use Node 24.7 ou superior. Na raiz do projeto execute

```sh
npm run teams
```

O comando cria dois projetos temporários, instala o arquivo local do contrato em cada um com npm offline e scripts de instalação desativados, e copia o SDK experimental. Confere o SQL de Vendas e consulta o status de Estoque com metadados simulados. Remove apenas os diretórios temporários que criou. Não envia o pacote para um registro. A checagem completa do repositório também compila cada projeto separadamente e testa erros de tipo.

## Contrato de Vendas

Em examples/teams/sales-events/src/index.mts a equipe define o conteúdo público uma única vez.

```ts
export const OrderCreated = Object.freeze({
  topic: 'order.created',
  owner: 'sales',
  fields: Object.freeze({id:'number', paid:'boolean'} as const)
})

export const OrderSettled = Object.freeze({
  topic: 'order.settled',
  owner: 'sales',
  fields: Object.freeze({order_id:'bigint', amount:'numeric', paid:'boolean'} as const)
})
```

`OrderCreated` permanece intacto. `OrderSettled` demonstra o uso de colunas `bigint` (`int8`) e `numeric` (`numeric`/`decimal`) entre equipes sem depender do runtime do SDK: ambos são inferidos como `string` decimal e validados em runtime antes do ACK sem perda de precisão ou escala.

O pacote local @demo/sales-events 1.0.0 inclui apenas o manifesto, o JavaScript e as declarações TypeScript. Não tem dependências de execução. O nome é ilustrativo e o manifesto private impede publicação acidental. Para instalar em outro projeto, copie o arquivo .tgz e execute no diretório de destino

```sh
npm install --offline --ignore-scripts ./demo-sales-events-1.0.0.tgz
```

Para regenerar o exemplo sem mudar a versão, use TypeScript 5.9.2 disponível no PATH.

```sh
cd examples/teams/sales-events
npm run build
npm pack --offline --ignore-scripts
```

Para distribuir alterações reais, versione o pacote e atualize as referências da demonstração. A versão npm é separada da assinatura do tópico no banco.

## Projeto de Vendas

Com o SDK copiado para o projeto e app criado por postgres(client), o instalador mantém o vínculo local.

```ts
import {OrderCreated} from '@demo/sales-events'
import {onInsert} from './postgres.mts'

await app.apply(onInsert('orders', OrderCreated))
```

Só a instalação precisa conhecer a tabela. Um INSERT comum do sistema existente continua suficiente.

## Projeto de Estoque

```ts
import {OrderCreated} from '@demo/sales-events'

await app.listen(OrderCreated, 'inventory', async (order, eventId) => {
  if (order.paid) await reserveOnce(order.id, eventId)
})
```

reserveOnce representa a função idempotente da equipe. O SDK entrega a posição como string decimal. Use o tópico e a posição para deduplicação. Para o status em paralelo, use outro cliente conectado e dedicado.

Os arquivos main.mts em sales e inventory são modelos para diretórios independentes que o comando teams monta. Cada um recebe postgres.mts, pg-migration.mts, kit.mts e engine.d.mts. O consumidor não importa código de Vendas além do pacote de contratos.

## O que acontece se o contrato mudar?

A assinatura persistida em `meta` registra tabela, tópico, responsável e campos do produtor; a view `contract` expõe a projeção pública (sem o nome físico da tabela) aos consumidores.

- **Evolução aditiva do produtor (`evolve`)**: após adicionar novas colunas `NOT NULL` à tabela de negócio, Vendas pode checar impacto offline com `checkEvolution(v1, v2, consumers, checks)`, revisar o SQL com `previewEvolve(sourceV2)` e aplicar `await app.evolve(sourceV2)` sem apagar histórico, cursores ou permissões. `evolve()` adquire `LOCK TABLE ... IN SHARE MODE` na tabela de negócio (permite leituras `SELECT` e aguarda `INSERT`s em andamento, respeitando `lock_timeout`) para garantir fronteira limpa entre eventos v1 e v2. Após evoluir, chamadas futuras de `grant`/`revoke`/`prune`/`resetToFloor` devem usar `sourceV2`. `apply()` continua estrito (`CONTRACT_MISMATCH` se a assinatura divergir) e nunca altera silenciosamente um tópico instalado.
- **Consumidores antigos (v1) convivem com produtores evoluídos (v2)**: `status`, `consume` e `listen` exigem que todos os campos declarados pelo consumidor existam no contrato do produtor com tipo idêntico. Em eventos v2, o handler v1 recebe **apenas a projeção dos campos que declarou**. Qualquer campo no payload fora do contrato do produtor (ou com tipo inválido) continua sendo bloqueado com `INVALID_PAYLOAD`.
- **Consumidores novos (v2) e eventos legados**: se um consumidor v2 tentar conectar antes de `evolve(sourceV2)`, falha com `CONTRACT_MISMATCH` antes de abrir grupo. Depois de `evolve`, eventos antigos gravados antes da evolução não possuem o campo novo: se um consumidor v2 lê-los, falha fechado com `INVALID_PAYLOAD` sem avançar o cursor (use `checkEvolution` para receber o alerta `DEPLOY_ORDER` e drenar eventos legados antes de exigir o campo novo).
- **Mudanças incompatíveis bloqueadas**: remover campo, mudar tipo, trocar `owner`, trocar tabela ou trocar operação (`insert`, `update` ou `delete`) falha com `BREAKING_CHANGE` (`K2005`) no banco e `compatible: false` em `checkEvolution` (`OPERATION_MISMATCH` para trocas cruzadas entre fontes físicas; quando `next` é contrato público, apenas contrato lógico é comparado). `checkEvolution` também bloqueia troca de unidade (`UNIT_MISMATCH`) e troca silenciosa de valor para o mesmo pedido sintético (`EXAMPLE_MISMATCH`, ex.: centavos para reais) sem incluir os valores das amostras nos issues.
- **Compatibilidade com PG 1/2**: a partir do MVP PG 3, o DDL exige a view `contract`, a tabela `consumers` com RLS, RLS em `progress` e `capture()` com `SECURITY DEFINER`. Instalações anteriores ao PG 3 falham fechado (`CONTRACT_MISMATCH` / `NOT_INSTALLED`) até reinstalação/migração. Valide evolução ponta a ponta em PostgreSQL real com `npm run pg:evolve`.

## Permissões no banco

A separação entre equipes agora cobre código, API e permissões SQL no PostgreSQL.

- `apply`, `preview`, `evolve`, `previewEvolve`, `prune`, `previewPrune`, `resetToFloor`, `previewResetToFloor`, `grant`, `revoke`, `previewGrant` e `previewRevoke` exigem uma fonte física criada por `onInsert`, `onUpdate` ou `onDelete` no projeto de Vendas. Contratos públicos (`OrderCreated`) são recusados em compilação e execução (`INVALID_SOURCE`).
- A instalação revoga acesso de `PUBLIC` no schema `"k2_<topico>"`, cria a view `contract` (`security_invoker = false`) sem expor o nome físico da tabela guardado em `meta`, habilita RLS em `progress` e `consumers` e define `capture()` como `SECURITY DEFINER` com `search_path = pg_catalog`.
- O papel da aplicação produtora precisa apenas de `INSERT` (ou `UPDATE`/`DELETE`, conforme o tópico) na tabela de negócio (`public.orders`), sem nenhum privilégio direto em `"k2_<topico>"`.
- Para autorizar Estoque no grupo `inventory` com um papel dedicado (sem `SUPERUSER` e sem `BYPASSRLS`):

```ts
await app.grant(onInsert('orders', OrderCreated), 'inventory', 'svc_inventory')
```

- Para inspecionar o SQL antes de aplicar, use `previewGrant(source, 'inventory', 'svc_inventory')` e `previewRevoke(source, 'inventory', 'svc_inventory')`.
- `app.revoke(source, 'inventory', 'svc_inventory')` remove o vínculo do grupo em `consumers` e revoga privilégios do schema apenas quando o papel não possuir outro grupo no mesmo tópico. Se a revogação ocorrer durante um `listen`, o ACK falha fechado (`CURSOR_CONFLICT` via RLS quando resta outro grupo, ou `PERMISSION_DENIED` quando o schema é revogado).
- Valide ponta a ponta em PostgreSQL real (criando e removendo banco e quatro papéis não-superuser temporários) com `npm run pg:isolation`.

### Limites de isolamento

- Não execute `apply` com papel `SUPERUSER` em produção: a função `capture()` roda com privilégios do dono do schema (`SECURITY DEFINER`). Use um papel dedicado dono da tabela e do schema.
- `pg_try_advisory_lock` e `LISTEN/NOTIFY` no PostgreSQL são compartilhados no banco e não possuem ACL por papel; o isolamento impede leitura de tabelas de negócio, leitura de `meta` e leitura/alteração de cursores de outros grupos, mas não impede contenção local de locks ou notificações entre papéis conectados ao mesmo banco.
- Catálogos de sistema do PostgreSQL (`pg_catalog.pg_class`, `pg_trigger`, `pg_proc`) continuam visíveis por padrão a papéis conectados ao mesmo banco; a view `contract` evita exposição da tabela física via API e tabela `meta`, mas não oculta metadados de catálogo do servidor.
