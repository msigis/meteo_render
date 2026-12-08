FROM ballerina/ballerina:2201.14.2
WORKDIR /home/ballerina
COPY . .
RUN bal build
EXPOSE 8080
CMD ["bal", "run"]