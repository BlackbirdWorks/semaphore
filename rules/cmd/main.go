// Command cmd evaluates the rule in rules.txt against the JSON object in test.json.
package main

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"log"
	"os"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/rules/parser"
)

func main() {
	err := run()
	if err != nil {
		log.Fatal(err)
	}
}

func run() error {
	jsonFile, err := os.ReadFile("test.json")
	if err != nil {
		return fmt.Errorf("error reading obj from file: %w", err)
	}

	rulesBytes, err := os.ReadFile("rules.txt")
	if err != nil {
		return fmt.Errorf("error reading rule from file: %w", err)
	}

	rulesString := string(rulesBytes)

	var info map[string]any

	unmarshalErr := jsonv2.Unmarshal(jsonFile, &info, jsonkit.Lenient())
	if unmarshalErr != nil {
		return fmt.Errorf("error decoding obj from file: %w", unmarshalErr)
	}

	evaluator, err := parser.NewEvaluator(rulesString)
	if err != nil {
		return fmt.Errorf("error making evaluator from the rule %v: %w", rulesString, err)
	}

	ans, debugErr, err := evaluator.ProcessDebug(info)
	if err != nil {
		return fmt.Errorf("evaluate rule: %w", err)
	}

	_, err = fmt.Fprintf(os.Stdout, `
		Rule: %v
		Object: %v
		Answer: %v
	`+"\n", rulesString, info, ans)
	if err != nil {
		return fmt.Errorf("write rule result: %w", err)
	}

	if debugErr != nil {
		_, err = fmt.Fprintln(os.Stdout, "Last debug error", debugErr)
		if err != nil {
			return fmt.Errorf("write debug error: %w", err)
		}
	}

	return nil
}
