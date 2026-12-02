// Package mongostore is the flag source of a MongoDB database: a flag set is one collection, read with one find, and the
// store answers with a virtual flag set file that it builds from the documents of the collection (one flag for each
// document, the way GO Feature Flag stores them). It is the only package of the flag sources that imports the MongoDB
// driver.
package mongostore
