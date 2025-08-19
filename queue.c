#include "queue.h"
#include "log.h"

// 新增的queue_create函数实现
int queue_create(queue_t *msgQRef, uint32_t maxSize, uint32_t maxNumber) {
    if (msgQRef == NULL) {
        log_error("Invalid queue reference.\n");
        return -1;
    }

    if (maxNumber > MAX_QUEUE_SIZE) {
        log_error("Max number of messages exceeds maximum queue size.\n");
        return -1;
    }

    queue_internal_t *internal = (queue_internal_t *)malloc(sizeof(queue_internal_t));
    if (internal == NULL) {
        log_error("Failed to allocate memory for queue internal structure.\n");
        return -1;
    }

    pthread_mutex_init(&internal->mutex, NULL);
    internal->use_sem = YES_SEM;
    internal->element_size = maxSize;
    sem_init(&internal->sem, 0, 0);
    internal->front = internal->rear = NULL;
    internal->size = 0;

    *msgQRef = (queue_t)internal;

    return 0;
}

// 修改后的queue_wait函数实现
int queue_wait(queue_t msgQRef, uint8_t *recvMsg, uint32_t size, uint32_t timeout) {
    if (recvMsg == NULL) {
        log_error("Invalid receive message pointer.\n");
        return -1;
    }

    if (msgQRef == NULL) {
        log_error("Queue reference is NULL or invalid.\n");
        return -1;
    }

    queue_internal_t *internal = (queue_internal_t *)msgQRef;
    if (size != internal->element_size) {
        log_error("Message size does not match queue element size.\n");
        return -1;
    }

    if (timeout == WAIT_FOREVER) {
        sem_wait(&internal->sem);
    } else if (timeout == NO_WAIT) {
        if (sem_trywait(&internal->sem) != 0) {
            return -1;
        }
    } else {
        // 暂不处理带超时的情况
        log_error("Timeout handling not implemented.\n");
        return -1;
    }

    pthread_mutex_lock(&internal->mutex);

    if (internal->size == 0) {
        log_error("queue is empty.\n");
        pthread_mutex_unlock(&internal->mutex);
        return -1;
    }

    queue_node_t *temp = internal->front;
    memcpy(recvMsg, temp->data, internal->element_size); // 拷贝数据
    internal->front = temp->next;
    if (internal->front == NULL) {
        internal->rear = NULL;
    }

    internal->size--;

    pthread_mutex_unlock(&internal->mutex);

    free(temp->data); // 释放节点数据
    free(temp);       // 释放节点结构体

    return 0;
}

// 修改后的queue_release函数实现
int queue_release(queue_t msgQRef, uint32_t size, uint8_t *msgPtr, uint32_t timeout) {
    if (msgPtr == NULL) {
        log_error("Invalid message pointer.\n");
        return -1;
    }

    if (msgQRef == NULL) {
        log_error("Queue reference is NULL or invalid.\n");
        return -1;
    }

    queue_internal_t *internal = (queue_internal_t *)msgQRef;
    if (size != internal->element_size) {
        log_error("Message size does not match queue element size.\n");
        return -1;
    }

    queue_node_t *newNode = (queue_node_t *)malloc(sizeof(queue_node_t));
    if (!newNode) {
        log_error("Failed to allocate memory for new node.\n");
        return -1;
    }

    // 分配并拷贝数据
    newNode->data = malloc(internal->element_size);
    if (!newNode->data) {
        log_error("Failed to allocate memory for data.\n");
        free(newNode);
        return -1;
    }
    memcpy(newNode->data, msgPtr, internal->element_size);

    newNode->next = NULL;

    pthread_mutex_lock(&internal->mutex);

    if (internal->size >= MAX_QUEUE_SIZE) {
        log_error("queue is full.\n");
        pthread_mutex_unlock(&internal->mutex);
        free(newNode->data);
        free(newNode);
        return -1;
    }

    if (internal->rear) {
        internal->rear->next = newNode;
    } else {
        internal->front = newNode;
    }
    internal->rear = newNode;
    internal->size++;

    pthread_mutex_unlock(&internal->mutex);

    sem_post(&internal->sem);

    return 0;
}

// 新增的queue_get_cnt函数实现
int queue_get_cnt(queue_t msgQRef, uint32_t *cnt_ptr) {
    if (cnt_ptr == NULL) {
        log_error("Invalid count pointer.\n");
        return -1;
    }
    if (msgQRef == NULL) {
        log_error("Queue reference is NULL or invalid.\n");
        return -1;
    }
    queue_internal_t *internal = (queue_internal_t *)msgQRef;
    pthread_mutex_lock(&internal->mutex);
    *cnt_ptr = internal->size;
    pthread_mutex_unlock(&internal->mutex);

    return 0;
}

// 新增的queue_delete函数实现
int queue_delete(queue_t msgQRef) {
    if (msgQRef == NULL) {
        log_error("Queue reference is NULL or invalid.\n");
        return -1;
    }
    queue_internal_t *internal = (queue_internal_t *)msgQRef;
    pthread_mutex_lock(&internal->mutex);
    while (internal->front != NULL) {
        queue_node_t *temp = internal->front;
        internal->front = temp->next;
        free(temp->data);
        free(temp);
    }
    internal->rear = NULL;
    internal->size = 0;
    pthread_mutex_unlock(&internal->mutex);

    if (internal->use_sem) {
        sem_destroy(&internal->sem);
    }
    pthread_mutex_destroy(&internal->mutex);
    free(internal);

    return 0;
}