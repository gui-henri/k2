# A · Primeiro pagamento

A loja recebeu o pedido sintético `P1` de R$ 42,00. Em `app/`, escreva uma aplicação TypeScript que grave o pedido e publique seu evento de pagamento na mesma transação. Use um identificador textual e expresse o valor em centavos.

Faça o financeiro ler o evento, exibir o identificador e o valor e guardar seu progresso. Mostre o que acontece quando você reinicia o leitor. Em seguida, tente registrar outro pedido com o valor enviado como texto. Demonstre que a aplicação rejeitou a tentativa sem gravar o segundo pedido nem publicar seu evento.

Use Node 24.7 e o kit fornecido em `kit/`. Trabalhe apenas em `app/`, com dados sintéticos e sem chamadas externas. Você pode consultar a documentação disponibilizada. Faça a tarefa sem assistentes ou ajuda técnica.

## Referência da SDK

Em um arquivo `.mts` dentro de `app/`, importe `event` e `openEvents` de `../kit/sdk.mts`. Execute com `node nome-do-arquivo.mts`. O módulo nativo `node:sqlite` fornece `DatabaseSync` e o método `exec(sql)` para criar as tabelas da aplicação.

| Operação | Comportamento |
| --- | --- |
| `event(topico, equipe, campos)` | Define o contrato. Os tipos dos campos são `'string'`, `'number'` e `'boolean'`. |
| `openEvents(caminho)` | Abre a API e inicializa o histórico no arquivo SQLite indicado. |
| `api.transaction(callback)` | Chama o callback síncrono com `tx`. As operações disponíveis são `tx.insert(tabela, objeto)` e `tx.emit(contrato, objeto)`. |
| `await api.consume(contrato, grupo, handler)` | Tenta um registro. O handler recebe dados e ID. Retorna falso se não houver trabalho. |
| `api.status(contrato, grupo)` | Retorna `cursor`, `pending` e `nextId`. |
| `api.close()` | Fecha a conexão após concluir as operações. |
