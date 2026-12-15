import { ExpressionEnum, Expression } from "../model";

export const expressionOptions: Expression[] = [
  {
    type: ExpressionEnum.Is,
    description: "==",
  },
  {
    type: ExpressionEnum.IsNotOneOf,
    description: "!=",
  },
  {
    type: ExpressionEnum.IsOneOf,
    description: "|",
  },
];

export const SEARCH_TEXT_KEY = "searchText";
