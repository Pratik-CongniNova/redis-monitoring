
.PHONY: clean compile test package dependencies build run

clean:
	mvn clean

compile:
	mvn compile

test:
	mvn test

package:
	mvn package

dependencies:
	mvn dependency:copy-dependencies -DoutputDirectory=target/dependency

build: clean
	mvn verify dependency:copy-dependencies -DoutputDirectory=target/dependency

run:
	java -cp "target/classes:target/dependency/*" com.pdf.producer.PdfJobProducer
