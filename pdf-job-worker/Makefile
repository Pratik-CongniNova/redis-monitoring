.PHONY: clean compile test package build run

clean:
	mvn clean

compile:
	mvn compile

test:
	mvn test

package:
	mvn package

build: clean
	mvn verify dependency:copy-dependencies -DoutputDirectory=target/dependency

run:
	java -cp "target/classes:target/dependency/*" com.pdf.worker.PdfJobWorker
