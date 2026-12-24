# O pedido vale R$ 42 ou R$ 0,42?

O financeiro divide `amount` por 100 porque espera centavos. Se pagamentos passar a enviar `42` em vez de `4200`, o financeiro registrará R$ 0,42. Os dois valores são números. O estoque só lê `pedido` e pode continuar funcionando.

Na raiz do projeto, compare os três cenários com uma chamada.

```sh
node scripts/contracts.mjs demo
```

| Cenário | O que mudou | Resultado esperado |
| --- | --- | --- |
| `breaking` | O produtor declara reais no campo que o financeiro lê em centavos | `UNIT_MISMATCH` para financeiro |
| `silent` | A declaração continua em centavos, mas a amostra do mesmo pedido passa de 4200 para 42 | `EXAMPLE_MISMATCH` para financeiro |
| `safe` | O produtor novo mantém `amount` e acrescenta `amountReais`. Os consumidores ainda leem os campos comuns | Compatível com ambas as versões do produtor |

## Como dois serviços colaboram

Abra `examples/contracts/safe/`. Os diretórios simulam dois repositórios independentes. Três arquivos descrevem o cenário.

| Arquivo | Quem declara o quê |
| --- | --- |
| `inventory.json` | O catálogo lista o evento, o responsável e as equipes inscritas. |
| `pagamentos/producers.json` | Pagamentos publica os campos e a amostra de cada versão ativa. |
| `operacoes/consumers.json` | Cada equipe declara só os campos que lê e os valores que espera para o mesmo pedido sintético. |

Use `string`, `boolean` e `number` para valores comuns. Para dinheiro, `BRL.cent` exige inteiro seguro e `BRL.real` aceita número finito. O verificador compara cada versão de consumidor com cada versão de produtor. Uma equipe inscrita sem declaração deixa a análise incompleta e bloqueia a aprovação. Uma equipe ausente das duas listas é invisível.

```sh
node scripts/contracts.mjs check examples/contracts/safe
node scripts/contracts.mjs generate examples/contracts/safe
```

Em CI, `check` retorna 0 quando as combinações declaradas passam, 1 quando há incompatibilidade e 2 quando a entrada é inválida. Em caso de falha, leia a equipe, o campo quando aplicável e a sugestão de migração. A geração usa as mesmas declarações para criar `generated/manifest.json` e `generated/types.d.ts` em um diretório novo dentro do cenário.

O manifesto omite os valores do exemplo. Os tipos usam marcas estruturais para distinguir centavos de reais, inclusive entre cópias do arquivo em serviços separados. A geração rejeita incompatibilidades e preserva a saída anterior se a pasta já existir. Para gerar novamente, use uma cópia limpa do cenário. Uma marca de tipo não converte valores nem valida dados recebidos pela rede.

### O que o compilador confere

Depois de gerar os tipos no cenário seguro, um arquivo TypeScript na raiz desse cenário pode usar

```ts
import type { Producers, Consumers } from './generated/types.js'

function paraFinanceiro(pago: Producers['v2']): Consumers['financeiro@1'] {
  return { amount: pago.amount }
}
```

Trocar `pago.amount` por `pago.amountReais` deve falhar na compilação. O check copia o modelo de teste `examples/contracts/type-test.mts` para uma pasta temporária com duas cópias das declarações. Ele verifica a interoperabilidade e exige que o compilador rejeite a unidade errada, um número sem unidade e o uso prematuro do campo novo.

## Quando trocar a leitura

Enquanto um produtor antigo estiver ativo, exigir `amountReais` pode quebrar a leitura. Experimente numa cópia de `safe`. Troque a projeção de financeiro para `"fields": {"amountReais": "BRL.real"}` e `"expected": {"amountReais": 42}`. Execute `check` na cópia. A versão antiga deve causar `FIELD_MISSING`. Antes de exigir o campo novo, considere também como serão lidos os eventos antigos ainda retidos.

**Limite da prova.** A CLI lê JSON e compara um pedido sintético. Uma amostra desatualizada pode esconder mudanças no código. O caso silencioso demonstra uma divergência de valor. Identificar sua causa exige investigar o produtor.

Por isso, `node scripts/check.mjs` também executa o produtor de exemplo v2 em `safe/pagamentos/publish.mjs` com SQLite em memória. O teste lê o evento gravado, compara os campos esperados pelos consumidores e verifica a amostra inteira. Uma mutação divide o valor original por 100 sem alterar o JSON. A suíte precisa detectar a divergência. Outros serviços precisam ligar seus próprios produtores a testes equivalentes.

Em sete execuções locais da demonstração no Windows com Node 24.7, a mediana foi 102 ms, de 96 a 129 ms, incluindo a criação de cada processo. O tempo não inclui geração nem compilação.

**Esforço estimado por inspeção.** A demonstração usa uma chamada e dois conceitos, unidade e valor esperado. Conferir e gerar a partir de declarações prontas usa duas chamadas e acrescenta três conceitos, inventário, campos consumidos e versões ativas. Essa contagem exclui preparar os arquivos e não mede aprendizado com usuários.
