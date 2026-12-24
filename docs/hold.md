# Transações longas no produtor

A decisão pendente é quando reservar a posição no log. No experimento anterior oito escritores simultâneos ficaram acima da meta de 5 ms de p95 mesmo a 200 linhas/s. Aqui medimos o caso em que o primeiro escritor continua trabalhando após o INSERT.

## Como executar

Com Node 24, pg 8 e as variáveis PGHOST, PGPORT, PGUSER, PGDATABASE e PGPASSWORD do teste anterior, execute no host de teste.

```sh
node k2-hold.mjs --create
```

O programa solicita um banco com nome aleatório usando template0, mantém esse banco após a execução e usa duas conexões de teste. Não altera parâmetros do servidor, não lê dados de negócio e não exclui bancos. A verificação local com `node k2-hold.mjs --test` testa apenas a matriz, o texto gerado e a verificação de resultados sintéticos. Não executa SQL.

## Método

A insere uma linha em uma transação explícita. Depois que o INSERT retorna, B tenta inserir outra chave em autocommit. A aguarda 0, 50, 100 ou 500 ms antes de solicitar COMMIT ou ROLLBACK. Há três repetições por combinação, alternando os modos após um aquecimento. A linha de controle não tem trigger. Os outros dois modos usam a mesma lógica por linha, incluindo reserva, evento e NOTIFY. Não há consumidores.

| Modo | Momento previsto da reserva |
|---|---|
| plain | Sem reserva |
| direct | No INSERT de A |
| deferred | No fim da transação, se houver commit |

A confirmação da posição é transacional. Em deferred o evento de B pode vir antes do de A. O teste compara os IDs nas duas tabelas, confere o contador e exige posições contíguas após cada tentativa. No rollback só B deve aparecer. Se o banco rejeitar uma operação, o teste para e informa a etapa.

## Como interpretar

Nas três linhas finais, bDoneBeforeRelease conta quantas vezes o cliente recebeu a confirmação de B antes de solicitar o encerramento de A. São seis tentativas por modo e duração, juntando commit e rollback. O resultado esperado em 500 ms é 6 para plain, 0 para direct e 6 para deferred. Se o próprio controle atrasar, investigar ruído antes de concluir. Em 0 ms não há sobreposição garantida.

Compare writeBMedianMs com heldMedianMs. Confira insertAMedianMs e finishAMedianMs, separando commit de rollback para identificar custo transferido ao fim da transação. verified valida a integridade dos dados. Não exige ganho de tempo.

O experimento usa um INSERT unitário. Não demonstra desempenho em lote nem resolve contenção entre commits simultâneos. O PostgreSQL exige triggers de restrição por linha para esse adiamento. SET CONSTRAINTS pode antecipar a execução. A captura diferida também pode gerar erros no commit e os eventos podem ficar indisponíveis dentro da própria transação até a execução da trigger.

Documentação do PostgreSQL 18 sobre [CREATE TRIGGER](https://www.postgresql.org/docs/18/sql-createtrigger.html) e [SET CONSTRAINTS](https://www.postgresql.org/docs/18/sql-set-constraints.html).
