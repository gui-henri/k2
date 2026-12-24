# Broker K2 · Publicar, reiniciar e reler

O teste responde a uma pergunta prática. O cliente consegue ler um evento depois que o servidor reinicia usando o mesmo arquivo? Use somente dados sintéticos e mantenha o servidor na interface local. O protocolo K2 é próprio. Clientes Apache Kafka não são compatíveis, mesmo na porta 9092.

## Ensaio automático

Na raiz do projeto, use Go 1.23 ou posterior e a dependência Protobuf indicada em [go.mod](../go.mod). Para rodar sem rede externa, use um ambiente com a dependência em cache.

```sh
go run ./cmd/k2demo
```

Esse comando reúne a publicação, o reinício e a leitura em um único ensaio local. Para acompanhar cada troca entre o servidor e o cliente, use o roteiro abaixo.

## Ensaio manual em dois terminais

Abra os dois terminais na mesma raiz. Escolha um arquivo novo para que a primeira posição seja 1. Se já existir um arquivo chamado `eventos.k2`, use outro nome nos dois comandos de inicialização. Reserve o arquivo para uma única instância do servidor.

**1. Inicie o servidor no primeiro terminal.** Deixe o processo em execução.

```sh
go run ./cmd/k2 serve -file eventos.k2 -addr 127.0.0.1:9092
```

**2. Publique no segundo terminal.** A CLI envia um exemplo sintético fixo para o endereço padrão `127.0.0.1:9092`. Espere `PUBLISHED` com offset 1.

```sh
go run ./cmd/k2 publish
```

**3. Leia o primeiro registro no segundo terminal.** Espere `RECORD` com offset 1. A saída permite acompanhar a posição sem imprimir os dados individuais do pedido.

```sh
go run ./cmd/k2 fetch -offset 1
```

**4. Reinicie e confira.** Interrompa o servidor com Ctrl+C no primeiro terminal. Execute novamente o comando do passo 1 com o mesmo caminho. Depois repita o passo 3 no segundo terminal, sem publicar outro evento. O registro na posição 1 deve continuar disponível. Ao terminar, encerre o servidor com Ctrl+C. O arquivo permanece no disco.

## Como interpretar o resultado

O **offset** identifica uma posição no histórico daquele arquivo, começando em 1. O servidor aceita um fluxo por arquivo. O cliente usa TCP e dispensa acesso ao disco do servidor. Cada `fetch` pede um registro específico. Repetir a consulta lê o mesmo registro. Para avançar, peça a próxima posição. O servidor não guarda o progresso do consumidor.

Com apenas um evento publicado, `go run ./cmd/k2 fetch -offset 2` deve retornar `EMPTY`. Isso indica que a posição está além do último registro. Já `INVALID_REQUEST` indica uma solicitação inválida, como offset zero ou `request_id` zero no protocolo. Um `STORAGE_ERROR` exige verificar o armazenamento antes de prosseguir.

Uma resposta de publicação perdida deixa o cliente em dúvida sobre a gravação. O cliente não repete a operação automaticamente. Reenviar pode criar outro registro com um novo offset. A aplicação precisa decidir quando salvar o progresso e como evitar que uma reentrega repita um efeito, como uma cobrança.

## O que fica no disco

O [log local](../broker/store/log.go) permite um escritor por arquivo e aceita de 1 byte a 1 MiB por evento. Cada registro traz 24 bytes de cabeçalho com assinatura, posição, tamanho e verificações CRC32C do conteúdo e do cabeçalho. A publicação só recebe confirmação depois que `Sync` termina com sucesso.

| Situação | Comportamento esperado |
| --- | --- |
| Processo encerrado após a confirmação | O mesmo arquivo permite reler o evento na posição confirmada. |
| Última escrita interrompida | Ao abrir, o servidor descarta a parte final incompleta se ela for reconhecível como início do próximo registro. |
| Registro completo com CRC incorreto | O servidor recusa a abertura. Preserve o arquivo para análise. |
| Erro de escrita ou sincronização | O log fecha e precisa ser reaberto. Confira o estado antes de tentar publicar de novo. |

O servidor percorre o arquivo inteiro na abertura e mantém um índice de posições em memória. Não há expiração de registros. O custo de reiniciar e o espaço usado crescem com o histórico. Esta versão não distingue uma escrita interrompida da perda física de parte do último registro já confirmado. Não há réplica, consenso ou garantia contra queda de energia. Use um arquivo de laboratório separado dos bancos da SDK SQLite. O bloqueio por flock no Unix é cooperativo. Preserve o caminho e use o ponteiro retornado por Open sem copiar o Log.

## Cliente Go

Dentro do módulo, importe `kafka2/broker/client`. Com o servidor local iniciado, uma função pode publicar dados binários e reler a mesma posição pela mesma conexão.

```go
func roundTrip(data []byte) ([]byte, error) {
    c, err := client.Dial("127.0.0.1:9092")
    if err != nil { return nil, err }
    defer c.Close()
    offset, err := c.Publish(data)
    if err != nil { return nil, err }
    return c.Fetch(offset)
}
```

O cliente retorna `io.EOF` para uma posição além do fim. Se a resposta se perder ou vier com outro ID, ele encerra a conexão e retorna `OUTCOME_UNKNOWN`. Uma publicação com `STORAGE_ERROR` também pode ter chegado ao disco antes de uma falha de sincronização. A CLI e o cliente restringem o endereço ao loopback. Ao chamar `server.Serve` diretamente, forneça um listener local. Não há TLS ou autenticação.

## Publicar em lote pela rede

Rode `go run ./cmd/k2demo -batch` para confirmar um lote de 100 eventos, interromper o processo do servidor, reabrir o log e conferir todos os bytes e o fim do fluxo. O exemplo abaixo usa o cliente Go com uma janela de até oito chamadas em trânsito.

```go
func publicar(addr string, eventos [][]byte) (uint64, error) {
    c, err := client.DialWithWindow(addr, 8)
    if err != nil { return 0, err }
    defer c.Close()
    return c.PublishBatch(eventos)
}
```

Em uma aplicação, reutilize a conexão. O lote já deve estar formado. Cada chamada bloqueia até receber resposta ou falhar. Para aproveitar a janela, compartilhe o cliente entre até oito goroutines nesse exemplo. Uma única chamada sequencial por vez deixa as demais vagas ociosas. `Dial` mantém a janela em 1. O limite se aplica às requisições admitidas. Limite também as goroutines produtoras para evitar acumular buffers aguardando vaga.

O servidor processa os frames em ordem na conexão. Chamadas concorrentes ganham offsets pela ordem efetiva de envio. O cliente verifica o identificador e entrega cada resposta à chamada correspondente. A janela aceita valores de 1 a 16. O prazo de 10 segundos começa depois de obter uma vaga, sem incluir espera anterior por admissão.

Cada lote admite de 1 a 1.000 eventos não vazios e no máximo 1 MiB de payload somado. Preserve os buffers até o retorno. O resultado é o primeiro offset de um intervalo contíguo com o tamanho do lote. `Publish` e `Fetch` preservam os campos anteriores. Um servidor C6.2 não entende `Batch` e responde `INVALID_REQUEST`. Atualize o servidor antes do cliente.

| Resposta | Interpretação |
| --- | --- |
| `BATCH_PUBLISHED` | O servidor confirmou o Sync. O cliente conferiu quantidade e intervalo de offsets. |
| `INVALID_REQUEST` | Entrada recusada. Uma operação incompatível também pode gerar esse código. |
| `UNAVAILABLE` | A solicitação não chegou a enviar bytes pelo cliente. |
| `OUTCOME_UNKNOWN` | Depois de começar o envio, a resposta se perdeu ou divergiu do esperado. A conexão é encerrada. |
| `STORAGE_ERROR` | A gravação pode ter persistido mesmo com falha. Inspecione o log antes de repetir. |

Sem confirmação não há garantia de tudo ou nada. Um prefixo completo pode reaparecer após uma gravação interrompida. A recuperação não deduplica novas tentativas. Use somente pares locais confiáveis. O servidor valida o limite de itens depois de decodificar o Protobuf. A representação em memória pode ultrapassar o tamanho do frame.

## Medição original de disco no C6

Para os resultados atuais de lotes, concorrência e publicação via TCP, veja [Desempenho do log e do broker](desempenho.md). A partir do C6.2 várias chamadas podem compartilhar um Sync. O comando abaixo exercita somente o produtor sequencial.

```sh
go test ./broker/store -run '^Example$' -bench '^BenchmarkAppendSync$' -benchtime=200x -count=3
```

Windows amd64, Ryzen 3 4300U, Go 1.26.4. Cada rodada usa um arquivo novo, 200 gravações sequenciais de 256 bytes com Sync individual e sem tráfego TCP. O ensaio mede Append com índice em memória, sem incluir a abertura.

| Rodada | Eventos/s | p50 em µs | p95 em µs |
| --- | ---: | ---: | ---: |
| 1 | 399,4 | 1.018 | 12.095 |
| 2 | 882,7 | 848,1 | 1.219 |
| 3 | 1.228 | 871,8 | 1.151 |

A variação da primeira rodada merece investigação. Os números não estimam a capacidade do servidor nem permitem comparação direta com os testes de SQLite, que usaram outros tamanhos e transações.

## Protocolo

O arquivo Go gerado acompanha o projeto. Para regenerar na raiz com Buf 1.72.0 e protoc-gen-go 1.36.12, rode `buf generate --path broker/pb/protocol.proto`. O contrato cobre os comandos. O payload permanece opaco e o log tem formato próprio.

O [contrato Protobuf v1](../broker/pb/protocol.proto) define `Request` com um `request_id` e uma operação. `Publish` leva um evento, `Fetch` leva um offset e `Batch` leva uma lista de bytes no campo 4 da requisição. A resposta de lote acrescenta `count` no campo 5. O identificador associa resposta e solicitação. Ele não evita publicações repetidas. A CLI omite o conteúdo no terminal, mas os bytes trafegam na conexão e ficam no arquivo. Não use dados reais ou credenciais.

O [transporte K2](../broker/wire/frame.go) delimita cada mensagem Protobuf com um cabeçalho de oito bytes. Os dois primeiros contêm `K2`, seguidos pela versão 1, um byte reservado igual a zero e quatro bytes de tamanho em ordem de rede. O tamanho cobre o corpo serializado inteiro, de 1 byte até 2 MiB, sem contar o cabeçalho. Um erro de enquadramento exige encerrar a conexão.

O [servidor](../broker/server/server.go) atende até 32 conexões simultâneas e fecha as excedentes. Dentro de cada conexão, processa uma solicitação por vez e define um prazo de 30 segundos para a leitura e a escrita de cada troca. Esse prazo de rede não cancela uma gravação em andamento.
