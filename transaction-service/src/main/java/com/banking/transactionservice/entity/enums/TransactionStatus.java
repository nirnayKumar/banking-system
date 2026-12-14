package com.banking.transactionservice.entity.enums;

/**
 * 
 * PENDING - > PROCESSING - > COMPLETED
 *                        - > PENDING VERIFICATION
 *                                                  - > COMPLETED           
 *                                                  - > FLAGGED
*                         - > FAILED           
*                         - > FLAGGED           
 */

public enum TransactionStatus {
    PENDING,
    PROCESSING,
    PENDING_VERIFICATION,
    COMPLETED,
    FAILED,
    FLAGGED    
}
