import type { Producers, Consumers } from './generated/types.js';
import type { Consumers as OtherService } from './other/types.js';
declare const paid: Producers['v2'];
const acrossRepos: OtherService['financeiro@1'] = paid;
const valid: Consumers['financeiro@1'] = paid;
const inCents: typeof paid.amount = valid.amount;
// @ts-expect-error reais must never be substituted for the legacy cents field
const invalid: Consumers['financeiro@1'] = {amount:paid.amountReais};
// @ts-expect-error an unvalidated number has no monetary unit
const raw: typeof paid.amount = 42;
// @ts-expect-error the original producer does not yet send the new field
type TooEarly = Producers['v1']['amountReais'];
