# Uma cobrança, duas tentativas

O financeiro registrou uma cobrança de R$ 42 e falhou antes de confirmar o evento. Na nova tentativa, como evitar cobrar duas vezes?

Na raiz do projeto, com Node 24.7, execute

```sh
node scripts/replay.mjs demo
```

A demonstração compara dois destinos simulados com a mesma entrada. Leia o JSON de saída e confira os contadores.

| Resultado | Tentativas | Cobranças simuladas | O que aconteceu |
| --- | ---: | ---: | --- |
| `control` | 2 | 2 | O destino aceitou a mesma cobrança duas vezes. |
| `fixed` | 2 | 1 | O destino reconheceu a chave da operação já executada. |

O evento pode voltar porque o consumidor falhou antes de salvar o progresso. A cobrança já registrada pelo destino sobrevive a essa falha. Por isso o exemplo corrige **o destino da cobrança**. Ele reconhece o mesmo evento e a mesma operação nas duas tentativas.

## Do evento pendente a um teste

Use apenas um banco de laboratório criado com este projeto e dados sintéticos. Suponha que o primeiro evento pendente de `financeiro` no tópico `pedido.pago.v1` seja o evento 7, do pedido `p1`, com `centavos` igual a 4200. O número 7 identifica o evento no log, não o pedido.

Em PowerShell, capture o JSON em uma variável. Isso preserva a mesma entrada para os dois testes sem sobrescrever um arquivo.

```powershell
$caso = node scripts/replay.mjs export ./laboratorio.sqlite
if ($LASTEXITCODE -ne 0) { throw 'Falha ao exportar o caso' }

$caso | node scripts/replay.mjs control -
if ($LASTEXITCODE -ne 1) { throw 'A duplicação esperada não foi reproduzida' }

$caso | node scripts/replay.mjs fixed -
if ($LASTEXITCODE -ne 0) { throw 'A correção falhou' }
```

O hífen indica leitura da entrada padrão. Para repetir a regressão em CI, guarde o JSON sintético como um arquivo de teste versionado e passe seu caminho no lugar do hífen. O comando `fixed` precisa retornar código de saída 0, `REPLAY_OK`, duas tentativas e um efeito. O controle deve retornar 1 e `DUPLICATE_EFFECT`. Entrada inválida deve retornar 2. Para automação, leia o JSON do resultado separadamente dos avisos do Node sobre SQLite.

Para transformar o caso em teste automático, crie um arquivo com nome novo em `examples/regressions/`, por exemplo `pedido-7.json`, e cole apenas o JSON exportado em UTF-8. Confira que não há dados reais. A suíte descobre cada arquivo `.json` e executa os dois modos duas vezes para verificar a repetibilidade. O projeto já inclui `p1.json` para experimentar esse fluxo.

```sh
node --test test/regressions.test.mjs
```

Sem ID, o exportador seleciona o primeiro evento pendente. Acrescente o ID como último argumento para exigir que a posição seja a esperada. Para transformar o caso em teste automático, grave a saída de exportação em um arquivo JSON novo em `examples/regressions/`. O exemplo abaixo se recusa a sobrescrever um arquivo existente. Use a variável obtida acima após as verificações.

```powershell
$destino = Join-Path (Get-Location) 'examples/regressions/caso-local.json'
$arquivo = [IO.File]::Open($destino, [IO.FileMode]::CreateNew)
try {
  $bytes = [Text.Encoding]::UTF8.GetBytes($caso)
  $arquivo.Write($bytes, 0, $bytes.Length)
} finally { $arquivo.Dispose() }
node --test test/regressions.test.mjs
```

Cada arquivo .json nessa pasta vira um teste que executa o controle e a correção duas vezes. A suíte não incorpora automaticamente a entrada padrão do último comando. O campo `nextInput` explica qual entrada a próxima etapa usa.

Exemplo completo de entrada com o último evento confirmado na posição 3

```json
{
  "version": 1,
  "topic": "pedido.pago.v1",
  "group": "financeiro",
  "eventId": 7,
  "cursor": 3,
  "pedido": "p1",
  "centavos": 4200
}
```

O cursor é a última posição confirmada pelo grupo no tópico de origem. Pode haver IDs de outros tópicos entre 3 e 7. Neste formato, só variam os dois números de posição. São inteiros seguros em JavaScript e devem satisfazer `0 <= cursor < eventId`.

## Até onde vale a prova

O exportador lê o banco original. A reprodução recebe apenas o JSON e usa um banco em memória separado. O cursor exibido identifica a posição original. O resultado não autoriza confirmar o evento de origem. O teste simula uma exceção entre o efeito e a confirmação. A deduplicação dura apenas dentro de uma execução. Um destino real precisaria armazenar a chave e o efeito de forma atômica e durável, distinguindo também origens com IDs iguais.

Os dois comportamentos são definidos no código do laboratório. Não há execução de plugins, de handlers fornecidos na entrada ou de cobranças reais. A demonstração não comprova a correção de um consumidor externo. Evite dados reais mesmo que pareçam compatíveis com o formato.

## Avaliação do fluxo

Contagem por inspeção dos comandos, sem participantes. Cada chamada da CLI conta como um passo. Os conceitos são os necessários para interpretar o resultado.

| Tarefa | Passos | Conceitos |
| --- | ---: | --- |
| Comparar as duas estratégias | 1 | 2 — tentativa e efeito |
| Reproduzir a partir de um banco sintético já preparado | 3 | 5 — os dois anteriores, ID do evento, cursor do grupo e caso exportado |
| Repetir a verificação de uma correção com o JSON salvo | 1 | 3 — tentativa, efeito e caso exportado |

A seleção automática dispensa conhecer o ID. Um limite permanece. O primeiro pendente pode simplesmente estar aguardando consumo. O log não registra por que o consumidor parou. A falha após a cobrança é uma hipótese injetada pelo teste.

A mediana local da demonstração foi 146 ms em sete chamadas com processos novos no Windows e Node 24.7 (128 a 186 ms). Inclui inicialização e saída do processo. Não mede o tempo de aprendizado nem o desempenho de um serviço distribuído.
