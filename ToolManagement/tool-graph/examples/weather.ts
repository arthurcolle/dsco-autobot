/** Convert a Fahrenheit observation to Celsius. @tool */
export function to_celsius(input: { fahrenheit: number }): { celsius: number } {
  return { celsius: (input.fahrenheit - 32) * 5 / 9 }
}

/** Convert a Celsius observation to Fahrenheit. @tool */
export function to_fahrenheit(input: { celsius: number }): { fahrenheit: number } {
  return { fahrenheit: input.celsius * 9 / 5 + 32 }
}
