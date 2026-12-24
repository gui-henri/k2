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
```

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

A assinatura persistida original é preservada. Para um contrato público, a consulta retira a tabela da assinatura antes de enviá-la ao cliente. Tópico, responsável, nomes e tipos de campos precisam coincidir exatamente, independentemente da ordem dos campos. A API antiga com fonte física também confere o nome da tabela. Uma divergência gera CONTRACT_MISMATCH antes de abrir um grupo. Um tópico ausente gera NOT_INSTALLED. O SDK recria o validador localmente em vez de chamar funções de validação do contrato recebido.

Nenhuma mudança de DDL é necessária nas instalações anteriores. Adicionar um campo também altera a assinatura. Ainda não há evolução automática de versões, conversão de payloads ou análise de impacto entre repositórios. Planeje a migração antes de trocar um contrato instalado.

## Limites de acesso

A separação é de código e de API. apply e preview requerem uma fonte construída pelo onInsert do SDK local. Isso não impede que um usuário com permissões SQL suficientes crie outra fonte ou consulte metadados diretamente. O MVP ainda usa o mesmo papel de banco na demonstração. Não compartilhe credenciais entre equipes de produção. O isolamento de permissões precisa de outro ciclo.

Para um teste de integração em uma base de laboratório nova, consulte o roteiro PostgreSQL. A demonstração já utiliza o contrato público para consumir, e a fonte física somente para instalação.
