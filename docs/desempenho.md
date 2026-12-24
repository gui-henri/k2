# Quanto custa confirmar um evento?

No ensaio local, escrever 280 bytes prontos levou em média 5,6 µs por operação na rodada mediana. Ao exigir também `Sync`, o tempo subiu para 781,5 µs. Aumentar o bloco para 28.000 bytes com a mesma barreira levou 830,7 µs. O custo da sincronização por chamada explica por que o agrupamento ajudou tanto neste disco.

## C6.3 · Publicação de lotes em uma conexão TCP

Com `PublishBatch`, lotes de 100 eventos prontos e janela de oito requisições, a mediana chegou a **71.569 eventos/s**. A meta de 50 mil foi superada em três das cinco rodadas. A rodada mais lenta ficou em 12.883. Com essa variação, não há evidência de capacidade sustentada de 50 mil eventos/s.

| Eventos por pedido TCP | Janela | Eventos/s | Faixa de eventos/s | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 767 | 278–996 | 1,02 | 2,12 | 4,01 |
| 1 | 8 | 795 | 481–1.116 | 9,43 | 13,92 | 20,21 |
| 100 prontos | 1 | 27.658 | 14.213–76.309 | 1,51 | 9,58 | 23,66 |
| 100 prontos | 8 | 71.569 | 12.883–81.525 | 10,29 | 16,25 | 24,08 |
| 100 com espera simulada | 1 | 12.451 | 5.574–14.819 | 6,81 | 12,38 | 19,04 |

Cada linha mostra a mediana de cinco rodadas de 500 chamadas, com 256 bytes por evento. As linhas de um evento usam a nova operação de lote com um item. O cliente Go e o servidor usam TCP em loopback, no mesmo processo. A conexão já está estabelecida e cada goroutine aguarda a própria confirmação antes da próxima chamada. O servidor processa em ordem e executa Sync antes da confirmação. Uma janela maior permite enviar mais cedo a próxima requisição, mas o tempo esperando atrás de outras requisições entra na latência.

A última linha simula o intervalo entre o primeiro e o centésimo evento a 20 mil eventos/s com uma pausa nominal de 4,95 ms antes de publicar. A espera inclui o atraso real do temporizador. Nesse cenário o p95 da chamada de publicação isolada foi de 6,16 ms e o p95 desde o primeiro evento foi de 12,38 ms. Esta simulação não sobrepõe a formação do lote seguinte ao envio e não modela chegadas independentes. Compare percentis dentro de cada cenário, sem somar ou subtrair percentis para estimar o custo de uma etapa.

O ensaio verifica todos os offsets iniciais, o conteúdo do último evento e o fim do log depois de parar o cronômetro. Para reproduzir os [25 resultados de transporte](transport-results.json), execute `node scripts/measure-go.mjs --transport`.

### Controle de ordem das janelas

Para conferir se a ordem dos testes favoreceu a janela 8, repetimos só os lotes prontos de 100 em seis pares alternando qual janela começava. Cada medição usou 500 chamadas e um arquivo novo. Reproduza os [12 resultados adicionais](window-results.json) com `node scripts/measure-go.mjs --paired`.

| Janela | Mediana de eventos/s | Mínimo–máximo | Rodadas acima de 50 mil |
| --- | ---: | ---: | ---: |
| 1 | 41.348 | 4.500–72.092 | 3 de 6 |
| 8 | 74.789 | 46.492–78.963 | 5 de 6 |

A janela 8 entregou mais eventos por segundo nos seis pares, mas a diferença foi menor que 1% em dois deles. O p95 da janela 8 ficou entre 13,70 e 16,20 ms. Na janela 1 variou de 2,48 a 126,31 ms. A alternância não elimina oscilações de carga. Mantenha o padrão de uma solicitação por vez para uso simples e avalie a janela 8 com o perfil de latência da aplicação. A referência de 50 mil é uma meta experimental, sem garantia de vazão contínua.

## C6.2 · Da chamada à confirmação

Medianas de cinco rodadas por cenário. A faixa mostra a menor e a maior vazão das cinco. Latências em milissegundos por chamada, incluindo a espera pela resposta no TCP. Cada percentil é a mediana dos respectivos percentis das rodadas.

| Caminho com Sync | Eventos/s | Faixa | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Log, um produtor, um evento | 1.189 | 771–1.207 | 1,017 | 1,214 | 2,125 |
| Log, um produtor, lote de 100 | 109.046 | 102.578–120.522 | 1,029 | 1,544 | 2,042 |
| Log, 16 produtores, um evento por chamada | 10.395 | 8.246–11.257 | 1,557 | 2,508 | 3,169 |
| TCP, um cliente | 1.038 | 914–1.211 | 1,000 | 1,548 | 2,028 |
| TCP, 16 clientes | 7.241 | 4.728–9.403 | 2,001 | 3,005 | 3,521 |

O lote pronto entregou 91,7 vezes a vazão individual no log. Cada chamada já recebeu os 100 eventos em memória. Se o produtor precisar esperar por novos pedidos até completar o lote, esse tempo entra na latência percebida. A meta exploratória de 100 mil eventos/s foi atingida somente no log em lote. No C6.2 cada publicação TCP levava um evento. Com 16 clientes a vazão agregada cresceu cerca de sete vezes em relação a um cliente, enquanto o p95 praticamente dobrou.

## Como publicar em lote

O método abaixo pertence a `*store.Log`. O servidor usa o mesmo motor para as publicações individuais.

```go
func publicar(log *store.Log, eventos [][]byte) (uint64, error) {
    return log.AppendBatch(eventos)
}
```

O retorno é o primeiro offset do lote. O evento de índice i fica em `primeiro + uint64(i)`. Os buffers devem permanecer intactos até o retorno. A validação rejeita o lote inteiro antes de escrever se houver um evento vazio, mais de 1.000 registros ou mais de 1 MiB de payload somado. Cada registro continua com o mesmo cabeçalho e CRC32C do C6.

Quando o arquivo está livre, o produtor grava imediatamente. Enquanto uma gravação está em andamento, as próximas chamadas podem formar um grupo. O primeiro solicitante desse grupo grava os eventos de todos e só libera os offsets depois de uma escrita completa e um Sync bem-sucedido. Nos ensaios com 16 produtores locais, 500 chamadas individuais usaram uma mediana de 62 sincronizações. Há um grupo em gravação e até um pendente. Chamadas excedentes ficam bloqueadas na admissão, mantendo seus próprios buffers. Cabe ao chamador limitar a concorrência.

**O lote não é uma transação atômica.** Um erro de escrita ou de sincronização fecha o log e devolve erro a todos os membros afetados. Um prefixo completo pode ser recuperado na próxima abertura mesmo sem confirmação. Repetir cegamente a operação pode duplicar registros. Não há deduplicação pelo broker.

## Controles do experimento

| Caminho | Individual, eventos/s | Lote de 100, eventos/s |
| --- | ---: | ---: |
| Log com Sync por operação | 1.189 | 109.046 |
| Log com Sync somente depois de parar o cronômetro | 166.856 | 2.903.550 |

Os controles sem sincronização medida existem apenas em arquivos de teste. Medem a aceitação pelo cache do sistema, sem a garantia de persistência no retorno. Em chamadas curtas, o relógio registrou intervalos abaixo de sua resolução. Por isso omitimos os percentis desses controles.

No ensaio isolado de CPU, os dois CRC32C custaram 32,79 ns, a alocação com cópia de um registro de 280 bytes custou 94,95 ns e adquirir e liberar um mutex sem disputa custou 9,92 ns. São microbenchmarks independentes. Não some esses números para estimar o custo de uma solicitação concorrente. A espera pelo disco e pela fila está fora do ensaio de mutex.

## Reprodução

```sh
node scripts/measure-go.mjs
```

O comando imprime JSON e usa somente arquivos temporários e TCP local. Os [56 resultados brutos](commit-results.json) foram obtidos em Windows amd64, Ryzen 3 4300U, Go 1.26.4, quatro processadores lógicos disponíveis ao teste. Os arquivos de cada cenário começam vazios. Não houve teste entre máquinas, replicação, falha elétrica ou comparação equivalente com Kafka, JetStream ou SQLite.

- Log e TCP usam 500 chamadas por rodada. São 50 mil eventos no lote de 100 e 500 nos demais cenários. Cada evento leva 256 bytes de payload. O log verifica os offsets e reabre o arquivo fora da medição. No TCP cada cliente mantém uma conexão aquecida com uma solicitação por vez, no mesmo processo do servidor. A verificação de offsets ocorre depois da medição.
- CPU usa três rodadas de 5 milhões de operações. Disco bruto usa três rodadas de 300 escritas sobre blocos previamente codificados, sem construção de índice. Os blocos repetem offsets e não devem ser usados como logs.
- Os cenários têm ordem fixa em cada rodada. A variação do disco, o cache e a carga do computador influenciam as medições. Use os valores como referência local para o próximo experimento.
