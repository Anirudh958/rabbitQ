#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <rabbitmq-c/amqp.h>
#include <rabbitmq-c/tcp_socket.h>

#define HOST "localhost"
#define PORT 5672
#define GUEST "cclient"
#define PASSWORD "myrabbitpass123"
#define QUEUE "test_queue"

void check_amqp(amqp_rpc_reply_t reply, const char *context){

	if(reply.reply_type !=AMQP_RESPONSE_NORMAL){
		fprintf(stderr,"RabbitMQ error: %s\n",context);
		exit(1);
	}

}

amqp_connection_state_t connect_rabbitmq(){

	amqp_connection_state_t conn = amqp_new_connection();

	amqp_socket_t *socket = amqp_tcp_socket_new(conn);

	if(!socket){
		fprintf(stderr, "Socket creation failed\n");
		exit(1);
	}
	int status = amqp_socket_open(socket,HOST,PORT);

	if(status!=AMQP_STATUS_OK){
		fprintf(stderr,"COuld not connect to rabbitMQ\n");
		exit(1);
	}

	amqp_rpc_reply_t login_reply = amqp_login(conn,"/",0,131072,0,AMQP_SASL_METHOD_PLAIN,GUEST,PASSWORD);
	check_amqp(login_reply,"RabbitMQ login failed\n");

	amqp_channel_open(conn,1);

	check_amqp(amqp_get_rpc_reply(conn),"Channel opening falied");

	amqp_queue_declare(conn,1,amqp_cstring_bytes(QUEUE),0,1,0,0,amqp_empty_table);

	check_amqp(amqp_get_rpc_reply(conn),"Queue declaration failed");

	printf("Connected to rabbitMQ successfully ! \n");
	return conn;
}

void produce_message(amqp_connection_state_t conn, int count){

for(int i=1;i<=count;i++){
	char message[256];
	snprintf(message,sizeof(message),"RabbitMQ message count %d\n",i);
	
	int status=amqp_basic_publish(conn,1,amqp_cstring_bytes(""),amqp_cstring_bytes(QUEUE),0,0,NULL,amqp_cstring_bytes(message));
	
	if(status!=AMQP_STATUS_OK){
		fprintf(stderr,"Publishing failed: %d\n",status);
		exit(1);
	}
	printf("Published: %s\n",message);
}
}

void consume_messages(amqp_connection_state_t conn){
	amqp_basic_consume(conn,1,amqp_cstring_bytes(QUEUE),amqp_empty_bytes,0,1,0,amqp_empty_table);
	check_amqp(amqp_get_rpc_reply(conn),"Consumer registration failed");

	printf("Waiting for messages...\n");

	while(1){
		amqp_envelope_t envelope;
		amqp_maybe_release_buffers(conn);
	
		amqp_rpc_reply_t result = amqp_consume_message(
					conn,
					&envelope,
					NULL,
					0);

	if(result.reply_type !=AMQP_RESPONSE_NORMAL){
		fprintf(stderr,"Message receiving failed\n");
		break;
	}

	printf("Recieved: %.*s\n", (int)envelope.message.body.len, (char *)envelope.message.body.bytes);

	amqp_destroy_envelope(&envelope);
	}
}

int main(int argc, char *argv[]){

	if(argc<2){
	  printf("Usage:\n");
	  printf("./rabbitmq-c publish [count]\n");
	  printf("./rabbitmq-c consume\n");
	  return 1;
	}

amqp_connection_state_t conn = connect_rabbitmq();

if(strcmp(argv[1],"publish")==0){
	int count=10;
	if(argc>=3){
		count=atoi(argv[2]);
	}
	produce_message(conn,count);
}
else if(strcmp(argv[1],"consume")==0){
	consume_messages(conn);
}
else{
	printf("Invalid mode\n");
}
amqp_channel_close(conn,1,AMQP_REPLY_SUCCESS);
amqp_connection_close(conn,AMQP_REPLY_SUCCESS);
amqp_destroy_connection(conn);
return 0;
}
