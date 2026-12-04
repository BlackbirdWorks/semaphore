// Package postgresstore is the flag source of a PostgreSQL database: a flag set file is one table, read with one
// SELECT, and the store answers with a virtual flag set file that it builds from the rows of the table (one flag for
// each row, the way GO Feature Flag stores them). It is the only package of the flag sources that imports the
// PostgreSQL driver.
package postgresstore
