/** An exact, validated JSON number token, including decimal and exponent forms. */
export class LosslessNumber {
  private constructor(readonly source: string) {
    Object.freeze(this);
  }

  static create(source: string): LosslessNumber {
    if (typeof source !== 'string' ||
        !/^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?(?![\s\S])/.test(source)) {
      throw new SyntaxError('Invalid JSON number token');
    }
    return new LosslessNumber(source);
  }
}
