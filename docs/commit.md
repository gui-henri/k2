# Commits simultâneos e lotes

O ensaio anterior manteve a segunda escrita livre durante a pausa em 18/18 tentativas com a trigger diferida. Este ensaio verifica o custo de disputar o contador no fim da transação e de atualizar a mesma linha muitas vezes em lote.

## Rodada no host

Use Node 24, pg 8 e as mesmas variáveis PGHOST, PGPORT, PGDATABASE, PGUSER e PGPASSWORD. No diretório do arquivo, execute

```sh
node k2-commit.mjs --create > commits.jsonl
```

A execução cria e mantém um banco novo com prefixo k2_commit_. O banco inicial só é usado para conferir a conexão e executar CREATE DATABASE. Os dados são sintéticos. Não há mudanças de configuração no servidor, leitores, slots ou limpeza de bancos anteriores. Até oito conexões de carga. Cada rajada envia até 800 linhas. Cadência média planejada de até 1.600 linhas/s. Há uma pausa mínima entre inícios de rajadas de 50 ms. Se uma rajada exceder 500 ms, a execução para após concluí-la. Os limites das sessões são 1,5 s para lock, 4 s para comando e 5 s ocioso em transação. Uma falha interrompe o teste e pode deixar resultados parciais na base isolada.

## Método e interpretação

São 48 cenários, com uma tentativa de rollback e um aquecimento fora das medições de cada cenário. As 12 rajadas medidas usam lotes de 1, 5 ou 100 linhas **por sessão**. Os dados têm 256 caracteres ASCII derivados do ID, conferidos na origem e no histórico. As posições devem ser únicas e cobrir exatamente o intervalo de 1 até o total incluindo o aquecimento.

| gate | Escritores | Método |
|---|---|---|
| insert | 1, 4, 8 | Após todos os BEGIN, cada sessão envia seu INSERT e em seguida seu COMMIT |
| commit | 4, 8 | Após todos os INSERTs, o cliente dispara os COMMITs juntos |

A barreira depois do INSERT só é possível para plain e deferred. As triggers imediatas podem segurar o contador até o commit e impedir as demais sessões de chegar à barreira.

| Modo | Reserva da posição |
|---|---|
| plain | Apenas pedidos, sem captura |
| statement | Uma atualização do contador por comando, usando o conjunto de linhas inseridas |
| direct | Uma atualização por linha durante o INSERT |
| deferred | Uma atualização por linha na confirmação |

Compare activeMs no gate insert para ver o impacto total e commitMs no gate commit para ver quanto da latência passou ao encerramento. As três últimas linhas resumem esses p95 para oito escritores. Compare deferred com direct para isolar o momento da reserva e com statement para avaliar o custo de perder o agrupamento por comando.

- insertMs e commitMs incluem ida e volta. activeMs é a soma por sessão, sem BEGIN nem espera artificial.
- gateWaitMs mede a espera entre a resposta do INSERT e o disparo do COMMIT. commitDispatchSpreadMs mede a dispersão desses disparos pelo cliente, sem garantir chegada simultânea ao servidor.
- burstMs vai do primeiro disparo de INSERT até o último COMMIT confirmado. Em 12 rajadas seu p95 equivale ao máximo. Compare também as medianas. Os p95 individuais têm 12, 48 ou 96 amostras por cenário.
- verified atesta integridade, sem impor uma meta de desempenho. Não mede capacidade máxima, consumo, WAL ou tráfego VPN quando executado em loopback.

Para validar o executor sem conexão, use node k2-commit.mjs --test. Os testes locais usam sessões simuladas e verificam a coordenação, a interrupção em caso de falha e rejeição de contagens inconsistentes. Não medem latências do PostgreSQL.
