// Package semaphore aids adding instrumentation to have feature flags in your
// app without any backend server.
//
// # Summary
//
// This package and its subpackages contain bits of code to have an easy feature
// flag solution with no complex installation to do on your infrastructure and
// without using 3rd party vendor for this.
//
// The semaphore package provides the entry point - initialization and the basic
// method to get your flags value.
//
// Before using the module you need to initialize it this way:
//
//	 import (
//		  "github.com/blackbirdworks/semaphore"
//		  "github.com/blackbirdworks/semaphore/retriever/httpretriever"
//		  ...
//	 )
//
//	 func main() {
//		  client, err := semaphore.New(&semaphore.Config{
//		      PollingInterval: 3 * time.Second,
//		      Retriever: &httpretriever.Retriever{
//		          URL:  "https://raw.githubusercontent.com/BlackbirdWorks/semaphore/main/testdata/flag-config.yaml",
//		      },
//		  })
//		  defer client.Close()
//		  ...
//
// This example will load a file from an HTTP endpoint and will refresh the flags every 3 seconds.
//
// Now you can evaluate your flags anywhere in your code.
//
//			  ...
//			  evaluationContext := ffcontext.NewEvaluationContext("user-unique-key")
//			  hasFlag, _ := client.BoolVariation("test-flag", evaluationContext, false)
//			  if hasFlag {
//			      //flag "test-flag" is true for the user
//			  } else {
//			     // flag "test-flag" is false for the user
//			  }
//			  ...
//	  }
package semaphore
