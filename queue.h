#ifndef _QUEUE_H_
#define _QUEUE_H_

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <semaphore.h>
#include <unistd.h>
#include <stdint.h>

#define MAX_QUEUE_SIZE 100 // 队列最大长度

typedef enum
{
    NO_SEM = 0,
    YES_SEM
} QUEUE_WITH_SEM_E;

typedef enum
{
	WAIT_FOREVER = (int)0xFFFFFFFF,
	NO_WAIT	  	= 0
} wait_e;

/**
 * 通用队列链表
 */
typedef struct queue_node
{
    void *data;
    struct queue_node *next;
} queue_node_t;

/**
 * 队列内部结构体
 */
typedef struct {
    queue_node_t *front;
    queue_node_t *rear;
    size_t size;
    pthread_mutex_t mutex;
    sem_t sem;
    int use_sem;
    size_t element_size; // 新增字段：每个元素的大小
} queue_internal_t;

typedef void * queue_t;

int queue_create
(
    queue_t   	        *msgQRef,       	/* OS message queue reference              */
    uint32_t         	maxSize,        	/* max message size the queue supports     */
    uint32_t         	maxNumber	      	/* max # of messages in the queue          */
);

int queue_wait
(
    queue_t   	        msgQRef,		/* message queue reference                 		*/
    uint8_t  	      	*recvMsg,       /* pointer to the message received         		*/
    uint32_t         	size, 			/* size of the message                     		*/
    uint32_t         	timeout         /* WAIT_FOREVER, NO_WAIT, or timeout  */
);

int queue_release
(
    queue_t		        msgQRef,        /* message queue reference                 			*/
    uint32_t         	size,           /* size of the message                     			*/
    uint8_t          	*msgPtr,        /* start address of the data to be sent    			*/
    uint32_t         	timeout         /* WAIT_FOREVER, NO_WAIT, or timeout   	*/
);

int queue_get_cnt
(
    queue_t		        msgQRef,        /* message queue reference                 		*/
    uint32_t     		*cnt_ptr    	/* out-parm to save the cnt of message queue	*/
);

int queue_delete
(
    queue_t	            msgQRef         /* message queue reference                 		*/
);

#endif