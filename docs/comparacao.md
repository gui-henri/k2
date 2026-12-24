# Comparação local C6.4

## Resultados

Windows amd64, Ryzen 3 4300U, Go 1.26.4, Node 24.7 e SQLite 3.50.4. Três rodadas por linha.

| Caminho | Eventos por operação | Mediana de eventos/s | Faixa entre rodadas | p95 mediano (ms/operação) |
| --- | ---: | ---: | ---: | ---: |
| K2 log direto | 1 | 287 | 55–323 | 6,18 |
| SQLite WAL/FULL | 1 | 688 | 188–693 | 2,47 |
| K2 TCP, janela 1 | 1 | 213 | 160–651 | 15,99 |
| K2 log direto | 100 | 60.393 | 57.904–65.297 | 3,71 |
| SQLite WAL/FULL | 100 | 17.497 | 5.385–42.686 | 3,58 |
| K2 TCP, janela 1 | 100 | 24.524 | 5.956–62.961 | 21,45 |

O SQLite teve maior mediana no individual e o K2 direto teve maior mediana em lote. A faixa do SQLite em lote é ampla e cruza a do K2 TCP. As diferenças de CPU, linguagem, cache e barreiras não foram isoladas. Esse resultado não permite declarar superioridade geral de um motor nem confirma capacidade sustentada do broker.

As publicações individuais do K2 ficaram abaixo das medições anteriores. O ambiente variou durante a execução. Preservamos as rodadas lentas e a ordem completa no JSON. Antes de definir metas de produção, medir por mais tempo em uma máquina com carga controlada e adicionar JetStream com política de confirmação explícita.

Nenhuma leitura perdeu ou alterou eventos na reabertura. Os testes somente verificam persistência após fechamento normal do worker. Não medem comportamento após falha de energia ou desligamento do sistema.

## Método

Os três caminhos medidos são o log Go diretamente, o mesmo log através do broker TCP local e uma tabela SQLite acessada pelo módulo nativo do Node. O SQLite usa WAL, synchronous=FULL, uma chave primária inteira, um BLOB e statement reutilizado. Cada transação salva um ou cem eventos. O K2 confirma depois de Sync por chamada. Ambos preservam os dados numa reabertura normal. Esse ensaio não simula falha elétrica.

Cada cenário tem três rodadas de três segundos de publicação sequencial, com arquivos novos. A ordem das seis configurações se inverte na segunda rodada. Os eventos têm 256 bytes de payload constante e os lotes já estão preparados. A latência por operação inclui o commit ou a resposta TCP. O cronômetro exclui compilação, conexão, criação do esquema, fechamento e conferência. Todos os registros são lidos após fechar e reabrir, conferindo conteúdo, sequência e quantidade.

O SQLite é uma referência otimizada de persistência embarcada. A SDK SQLite do projeto não participa. A tabela não tem contratos, índice por tópico ou cursores. O broker TCP usa uma conexão e janela 1. A comparação do log direto com SQLite ajuda a investigar armazenamento. A linha TCP inclui os custos de serialização, rede e servidor. Os runtimes são diferentes, portanto não se pode atribuir a diferença exclusivamente ao formato de armazenamento.

As medianas de vazão e de percentis são calculadas separadamente sobre as três rodadas. O p95 é a latência de confirmação de uma operação inteira. Num lote de cem, o tempo de formar o lote não está incluído. Não há medição de CPU ou memória residente neste ensaio.

## Reprodução

```sh
node scripts/compare.mjs 3 3
```

Os argumentos indicam segundos por cenário e número de rodadas. O comando imprime JSON e progresso, compila o trabalhador Go em diretório temporário e remove os arquivos usados ao terminar. São necessários Node 24.7, Go e a dependência Protobuf já utilizada pelo projeto. Para testar intervalos maiores, use por exemplo `node scripts/compare.mjs 15 5`.

Os [resultados brutos](comparison-results.json) registram versão, contagem conferida, duração, percentis e tamanho do arquivo após fechamento.

## JetStream pendente

O binário NATS não está disponível no ambiente e a tentativa de obter a versão oficial no GitHub falhou na resolução DNS. Não foi executado nem recebeu estimativa de desempenho. Para a próxima coleta, preparar um servidor local com FileStorage e uma réplica, registrando versão e política de sincronização.

A documentação de [replicação e sincronização](https://docs.nats.io/learn/clustering/replication-and-r3) explica que o PubAck com sincronização periódica pode anteceder a persistência física. A política `sync_interval: always` precisa ser confirmada na versão testada antes de compará-la com os commits sincronizados deste ensaio. Registrar também o padrão periódico como um cenário com garantia diferente. Não equiparar confirmação de publicação, Sync e quórum.
