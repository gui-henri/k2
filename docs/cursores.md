# Comparação de progresso dos consumidores

No host PostgreSQL, rode com Node 24, pg 8 e as mesmas variáveis PGHOST, PGPORT, PGUSER, PGDATABASE e PGPASSWORD do ensaio anterior. Não coloque credenciais no arquivo.

```sh
node k2-cursors.mjs --create 10 > cursores-10.jsonl
```

A duração é por cenário, seis no total. A opção 60 leva cerca de seis minutos. Cada execução cria um banco aleatório a partir de template0 e o mantém para conferência. O banco de conexão inicial serve apenas para conferir o nome e executar CREATE DATABASE. O teste não exclui bancos nem usa tabelas existentes. Carga alvo de 200 linhas/s, quatro conexões de escrita escalonadas, cinco linhas de 256 bytes por comando, uma consulta por chave a cada 50 ms mais o tempo de resposta. Até 11 conexões de carga. A rodada é interrompida se a leitura de controle ou uma escrita exceder 500 ms, ou se o atraso observado ultrapassar 500 eventos. Isso não limita o impacto em outras aplicações. Prefira uma instância de teste para cargas maiores.

| Cenário | O que comparar |
|---|---|
| base_ | Apenas pedidos. Referência para escrita e WAL |
| jobs_ | Uma linha por entrega. Busca novamente logo após cada ACK |
| fast_ | Mesmos jobs. Após lote parcial, aguarda aviso ou verificação em um segundo |
| tx_ | Mesma espera otimizada. Contador bloqueado na transação de escrita. Um cursor por grupo |
| async_ | Mesmo consumo. Um sequenciador atribui posições após o commit em lotes de até 100, com dois canais de aviso |
| grouped_ | Mesmo contador de tx_. Um processo junta ACKs de grupos distintos em um UPDATE após 2 ms |

Não inferir ordenação global de negócio. O cenário async_ atribui posições na ordem em que os eventos são selecionados para sequenciamento. Há um leitor por grupo e um único sequenciador. Sem retenção, efeitos externos ou handlers reais. No agrupamento cada grupo confirma somente o lote já lido. Uma divergência na posição anterior pode permitir o avanço de outros grupos no mesmo comando antes de o teste abortar. Não há promessa de atomicidade entre grupos.

## Critérios de leitura

- Cada linha de cenário deve ter verified verdadeiro, missed e lagFinal iguais a zero. A verificação por grupo cobre todos os IDs enviados e rejeita duplicatas. A recuperação deliberadamente relê eventos sem ACK.
- Compare o maior p95 de ackMs dos cinco grupos com 20 ms. A medição parte do início do INSERT. Examine writeMs e lookupMs separadamente.
- Compare clusterWalBytes com base_ da mesma rodada, sob igual quantidade de commits. Meta abaixo de 3 vezes. O contador agrega todo o cluster. Outras cargas, checkpoints e a ordem fixa podem alterar o resultado. Não equivale ao espaço retido.
- Compare empty e reads de jobs_ e fast_, e ackStatements de tx_ e grouped_. A redução de comandos não implica igual redução de WAL, pois as linhas de progresso continuam sendo atualizadas. sequencerStatements conta consultas do sequenciador, inclusive vazias.
- Quatro escritores escalonados não simulam alta contenção. O teste antes da carga força commits invertidos em jobs e async. No contador transacional exige que a segunda escrita encontre o bloqueio, faz rollback dela e tenta novamente após o commit da primeira.

## Controle local

`node scripts/accept-cursors.mjs` usa SQLite com WAL FULL, notificações simuladas e execução síncrona no Node. Exercita IDs fora de ordem sequencialmente. Não mede locks concorrentes ou WAL do PostgreSQL. A opção --control usa o script antigo e deve falhar por falta dos novos cenários.

Resultados de uma rodada local de 10 s por cenário em docs/cursor-local.jsonl. Todos com 2.000 linhas, zero janelas perdidas e zero pendências.

| Cenário | p95 escrita ms | Maior p95 ACK ms | Leituras vazias por grupo | Comandos ACK |
|---|---:|---:|---:|---:|
| base_ | 2,41 | — | — | 0 |
| jobs_ | 2,62 | 12,09 | 401 / 801 | 2.000 |
| fast_ | 3,38 | 13,49 | 1 / 401 | 2.000 |
| tx_ | 2,17 | 10,95 | 1 / 401 | 2.000 |
| async_ | 2,21 | 48,74 | 1 / 401 | 2.000 |
| grouped_ | 2,65 | 18,18 | 1 / 401 | 400 |
